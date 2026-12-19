use std::collections::BTreeSet;

use super::*;
use crate::{AggregateFinalizationInputReason, AggregateMemberId};

mod coverage;

#[cfg(test)]
mod tests;

use coverage::{AggregateAllocations, AggregateCoverage};

/// Find a checked enclosing type binding without binding the constructor's own formals.
fn captured_enum_backing(
    context: &crate::AggregateConstructionContext,
    key: crate::SubstitutionKey,
) -> Option<crate::TypeId> {
    context
        .source_context()?
        .owners()
        .iter()
        .find_map(|owner| match owner {
            crate::CapturedAggregateOwner::Procedure { selected, .. } => selected
                .selected
                .specialization
                .as_ref()?
                .substitution
                .get(&key)?
                .type_value(),
            crate::CapturedAggregateOwner::Aggregate { context, .. } => context
                .own_arguments()
                .get(&key)
                .and_then(|value| value.type_value())
                .or_else(|| captured_enum_backing(context, key)),
            _ => None,
        })
}

/// Select the integer backing from this construction's checked bindings, not the template IDs.
fn selected_source_enum_backing(
    types: &crate::TypeInterner,
    context: &crate::AggregateConstructionContext,
    backing: crate::TypeId,
) -> Option<crate::TypeId> {
    let source = context.source_context()?;
    let selected = match types.get(backing) {
        Some(crate::Type::Parameter { identity, .. }) => {
            let key = crate::SubstitutionKey::Generic(*identity);
            context
                .own_arguments()
                .get(&key)
                .and_then(|value| value.type_value())
                .or_else(|| captured_enum_backing(context, key))?
        },
        _ => backing,
    };
    matches!(types.get(selected), Some(crate::Type::Primitive(primitive))
        if primitive.integer_representation(source.source_image().target()).is_some())
    .then_some(selected)
}

pub(super) fn try_borrow_records<T>(
    lock: &Mutex<T>,
) -> Result<MutexGuard<'_, T>, SemanticInputError> {
    lock.try_lock().map_err(|error| match error {
        std::sync::TryLockError::WouldBlock => SemanticInputError::BorrowUnavailable,
        std::sync::TryLockError::Poisoned(_) => SemanticInputError::Poisoned,
    })
}

/// Check new reads against the reader's frozen selections. Only after direct
/// admission may a caller supply the Shape that owns a nested namespace read.
pub(super) fn require_frozen_content<'a>(
    pins: &AggregateReadPins,
    source: &Arc<SemanticStoresImage>,
    reads: impl Iterator<Item = &'a SourceRead>,
    admitted_shape_uses_namespace: impl Fn(&super::SelectedMemberNamespace) -> bool,
) -> Result<(), SemanticInputError> {
    for read in reads {
        if let SourceRead::SelectedNamespace(namespace) = read {
            let id = namespace.definition().id;
            let selected_shape_uses_namespace = matches!(
                pins.source.get(&SourceReadKey::SelectedShape(id)),
                Some(SourceRead::SelectedShape(shape)) if shape.uses_namespace(namespace)
            );
            if !selected_shape_uses_namespace
                && !admitted_shape_uses_namespace(namespace)
                && (pins.get(&id).is_some()
                    || [
                        SourceReadKey::Content(id),
                        SourceReadKey::ProvisionalContent(id),
                        SourceReadKey::ImageAggregate(id),
                    ]
                    .into_iter()
                    .any(|key| pins.source.contains_key(&key)))
            {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
        }
        if let SourceRead::SelectedShape(shape) = read {
            let id = shape.definition().id;
            if pins
                .get(&id)
                .is_some_and(|captured| !Arc::ptr_eq(captured, shape.definition()))
                || [
                    SourceReadKey::SelectedShape(id),
                    SourceReadKey::Content(id),
                    SourceReadKey::ProvisionalContent(id),
                    SourceReadKey::ImageAggregate(id),
                ]
                .into_iter()
                .filter_map(|key| pins.source.get(&key))
                .any(|previous| match previous {
                    SourceRead::SelectedShape(previous) => !previous.same_issuance(shape),
                    SourceRead::Content(content) => {
                        // An already selected composed layout can retain the exact lexical
                        // publication from which it was built, not arbitrary older Content.
                        !Arc::ptr_eq(content.definition(), shape.definition())
                            && !(pins
                                .source
                                .get(&SourceReadKey::SelectedShape(id))
                                .is_some_and(|selected| selected.same_facet(read))
                                && shape.retains_lexical_content(content.publication()))
                    },
                    SourceRead::ProvisionalContent(content) => {
                        !Arc::ptr_eq(content.definition(), shape.definition())
                    },
                    SourceRead::ImageAggregate(image) => {
                        !Arc::ptr_eq(&image.definition, shape.definition())
                    },
                    SourceRead::Namespace(_)
                    | SourceRead::Member(_)
                    | SourceRead::SelectedNamespace(_)
                    | SourceRead::SelectedMemberType(_) => false,
                })
            {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
        }
        if let SourceRead::Content(content) = read {
            let id = content.aggregate_id();
            for captured in [pins.get(&id), pins.image_aggregate(id, source)]
                .into_iter()
                .flatten()
            {
                if captured.source_complete && !Arc::ptr_eq(captured, content.definition()) {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
            }
        }
    }
    Ok(())
}

/// Exact source selections shared by frozen receipts and construction images.
#[derive(Clone, Debug, Default)]
pub(super) struct SourceReads(Arc<BTreeMap<SourceReadKey, SourceRead>>);

impl SourceReads {
    pub(super) fn conflicts_with_completed_record(&self, expected: &Arc<AggregateDef>) -> bool {
        self.conflicts_with_completed_record_except_content(expected, None)
    }

    /// Check all whole-record reads except the exact authenticated predecessor.
    pub(super) fn conflicts_with_completed_record_except_content(
        &self,
        expected: &Arc<AggregateDef>,
        predecessor: Option<&SourceRead>,
    ) -> bool {
        let id = expected.id;
        [
            SourceReadKey::Content(id),
            SourceReadKey::ProvisionalContent(id),
            SourceReadKey::ImageAggregate(id),
        ]
        .into_iter()
        .filter_map(|key| self.get(&key))
        .any(|read| {
            if matches!(read, SourceRead::Content(_))
                && predecessor.is_some_and(|predecessor| predecessor.same_facet(read))
            {
                return false;
            }
            let record = match read {
                SourceRead::Content(content) => content.definition(),
                SourceRead::ProvisionalContent(content) => &content.definition,
                SourceRead::ImageAggregate(image) => &image.definition,
                _ => unreachable!("whole-record read key"),
            };
            !Arc::ptr_eq(record, expected)
        })
    }

    fn extend_changed(&mut self, reads: impl IntoIterator<Item = (SourceReadKey, SourceRead)>) {
        for (key, read) in reads {
            if !self
                .get(&key)
                .is_some_and(|previous| previous.same_facet(&read))
            {
                self.insert(key, read);
            }
        }
    }

    /// Authenticate every read against the image and detach only for changed reads.
    pub(super) fn refresh_for_image(
        &mut self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> Result<(), SemanticInputError> {
        let mut replacements = Vec::new();
        for (key, read) in self.0.iter() {
            let refreshed = read.refresh_for_image(source, facets)?;
            if !read.same_read(&refreshed) {
                replacements.push((*key, refreshed));
            }
        }
        if !replacements.is_empty() {
            Arc::make_mut(&mut self.0).extend(replacements);
        }
        Ok(())
    }
}

impl SemanticInputReceipt {
    /// Whether this receipt observes a concrete aggregate facet rather than
    /// merely naming the nominal type in its value closure.
    pub fn selects_aggregate_facet(&self, aggregate: AggregateId) -> bool {
        self.aggregates.iter().any(|(id, _)| *id == aggregate)
            || self
                .source_members
                .values()
                .any(|read| read.aggregate_id() == aggregate)
    }

    /// Project the exact whole records selected by this receipt, not merely
    /// available in the image. A whole record can still be incomplete; this
    /// grants no member completion beyond the products carried by that record.
    pub fn selected_whole_aggregate_records(
        &self,
        records: &SemanticImageRecords<'_>,
    ) -> Result<impl Iterator<Item = Arc<AggregateDef>>, SemanticInputError> {
        Ok(project_selected_aggregate_records(
            self,
            AggregateRecordProjection::WholeValues(records),
        )?
        .into_values()
        .map(|record| Arc::clone(record.definition())))
    }

    /// The replay of a completed composition's Shape may recover its lexical
    /// predecessor as a dependency. Keep the evidence in the admitted Shape,
    /// not as a second current record of the receiving executable.
    pub(super) fn project_layout_predecessor(
        &mut self,
        completed: &super::CompletedMemberComposition,
    ) {
        let id = completed.definition().id;
        let mut content_record = None;
        let key = SourceReadKey::Content(id);
        if let Some(SourceRead::Content(content)) = self.source_members.get(&key)
            && completed.retains_lexical_content(content.publication())
        {
            content_record = Some(Arc::clone(content.definition()));
            self.source_members.remove(&key);
        }
        let key = SourceReadKey::ImageAggregate(id);
        if let Some(SourceRead::ImageAggregate(read)) = self.source_members.get(&key)
            && (completed.retains_lexical_record(&read.definition)
                || content_record
                    .as_ref()
                    .is_some_and(|content| Arc::ptr_eq(content, &read.definition)))
        {
            self.source_members.remove(&key);
        }
        if let Ok(index) = self.aggregates.binary_search_by_key(&id, |(id, _)| *id) {
            let (_, record) = &self.aggregates[index];
            if completed.retains_lexical_record(record)
                || content_record
                    .as_ref()
                    .is_some_and(|content| Arc::ptr_eq(content, record))
            {
                self.aggregates.remove(index);
            }
        }
    }

    /// Keep exact predecessor reads in their producer instead of selecting
    /// them as a second record in the receiver. Direct reads must still agree
    /// with the receiver's selections.
    pub(super) fn project_nested_predecessors(
        &mut self,
        pins: &AggregateReadPins,
        incoming: Option<&SourceReads>,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> Result<(), SemanticInputError> {
        let mut closed = Vec::new();
        for (key, dependency) in self.source_members.iter() {
            if let SourceRead::Content(content) = dependency {
                let id = content.aggregate_id();
                if facets.completed_composition(id).is_some_and(|composition| {
                    composition.retains_lexical_content(content.publication())
                        && pins
                            .get(&id)
                            .is_some_and(|record| Arc::ptr_eq(record, composition.definition()))
                }) {
                    dependency.authenticate_image(source, facets)?;
                    // Some producers carry the same Content allocation as a
                    // whole-record dependency as well as a source read.
                    if let Ok(index) = self.aggregates.binary_search_by_key(&id, |(id, _)| *id)
                        && Arc::ptr_eq(&self.aggregates[index].1, content.definition())
                    {
                        self.aggregates.remove(index);
                    }
                    closed.push(*key);
                }
                continue;
            }
            let SourceRead::SelectedShape(shape) = dependency else {
                continue;
            };
            let id = shape.definition().id;
            let retained = pins.content_for_shape(shape)?.is_some();
            let delivered = match incoming.and_then(|reads| reads.get(&SourceReadKey::Content(id)))
            {
                Some(read @ SourceRead::Content(content))
                    if content.publication.closes_shape(shape)
                        && pins.get(&id).is_none_or(|pin| {
                            content.publication.accepts_shape_pin(shape, pin)
                        }) =>
                {
                    read.authenticate_image(source, facets)?;
                    true
                },
                _ => false,
            };
            if retained || delivered {
                dependency.authenticate_image(source, facets)?;
                closed.push(*key);
            }
        }
        for key in closed {
            self.source_members.remove(&key);
        }
        Ok(())
    }
}

impl Deref for SourceReads {
    type Target = BTreeMap<SourceReadKey, SourceRead>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SourceReads {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}

impl From<BTreeMap<SourceReadKey, SourceRead>> for SourceReads {
    fn from(reads: BTreeMap<SourceReadKey, SourceRead>) -> Self {
        Self(Arc::new(reads))
    }
}

impl IntoIterator for SourceReads {
    type Item = (SourceReadKey, SourceRead);
    type IntoIter = std::collections::btree_map::IntoIter<SourceReadKey, SourceRead>;

    fn into_iter(self) -> Self::IntoIter {
        Arc::unwrap_or_clone(self.0).into_iter()
    }
}

impl<'a> IntoIterator for &'a SourceReads {
    type Item = (&'a SourceReadKey, &'a SourceRead);
    type IntoIter = std::collections::btree_map::Iter<'a, SourceReadKey, SourceRead>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct AggregateReadPins {
    whole: BTreeMap<AggregateId, Arc<AggregateDef>>,
    pub(super) source: SourceReads,
}

impl Deref for AggregateReadPins {
    type Target = BTreeMap<AggregateId, Arc<AggregateDef>>;

    fn deref(&self) -> &Self::Target {
        &self.whole
    }
}

impl DerefMut for AggregateReadPins {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.whole
    }
}

pub(super) type AggregateReadReceiptRecords = (SourceReads, Vec<(AggregateId, Arc<AggregateDef>)>);

impl FromIterator<(AggregateId, Arc<AggregateDef>)> for AggregateReadPins {
    fn from_iter<T: IntoIterator<Item = (AggregateId, Arc<AggregateDef>)>>(iter: T) -> Self {
        Self {
            whole: iter.into_iter().collect(),
            source: SourceReads::default(),
        }
    }
}

impl AggregateReadPins {
    /// Whether a whole-record selection already commits this scope to a
    /// different allocation. Shape alone does not commit the record's defaults.
    pub(super) fn conflicts_with_completed_record(&self, expected: &Arc<AggregateDef>) -> bool {
        let id = expected.id;
        self.get(&id)
            .is_some_and(|record| !Arc::ptr_eq(record, expected))
            || self.source.conflicts_with_completed_record(expected)
    }

    /// Recover the exact Content for a Shape without changing this scope's
    /// selections. A frozen receipt omits redundant whole-record pins covered
    /// by Content, but an independent pin may not disagree with it.
    fn content_for_shape(
        &self,
        shape: &super::SelectedMemberShape,
    ) -> Result<Option<&Arc<AggregateDef>>, SemanticInputError> {
        let id = shape.definition().id;
        let Some(SourceRead::Content(content)) = self.source.get(&SourceReadKey::Content(id))
        else {
            return Ok(None);
        };
        let definition = content.definition();
        if !content.publication.closes_shape(shape)
            || self
                .get(&id)
                .is_some_and(|pin| !content.publication.accepts_shape_pin(shape, pin))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        Ok(Some(definition))
    }

    /// Identify the selected writer that closes a replayed read. A scoped
    /// reader may still pin the exact incomplete Shape physically; that does
    /// not authorize a different writer or an independent whole-record read.
    pub(super) fn closing_content_provenance(
        &self,
        retained: &SourceReads,
        read: &SourceRead,
        facets: &MemberFacets,
    ) -> Option<&SourceRead> {
        if let Some(proof) = self.frozen_content_provenance(retained, read, facets) {
            return Some(proof);
        }
        let SourceRead::SelectedShape(shape) = read else {
            return None;
        };
        let id = shape.definition().id;
        let shape_key = SourceReadKey::SelectedShape(id);
        let content_key = SourceReadKey::Content(id);
        let proof @ SourceRead::Content(content) = self.source.get(&content_key)? else {
            return None;
        };
        (self
            .get(&id)
            .is_some_and(|pin| !pin.source_complete && Arc::ptr_eq(pin, shape.definition()))
            && matches!(self.source.get(&shape_key),
                Some(SourceRead::SelectedShape(selected)) if selected.same_issuance(shape))
            && matches!(retained.get(&shape_key),
                Some(SourceRead::SelectedShape(selected)) if selected.same_issuance(shape))
            && facets
                .selected_shape(id)
                .is_some_and(|selected| selected.same_issuance(shape))
            && retained
                .get(&content_key)
                .is_some_and(|prior| prior.same_facet(proof))
            && !self
                .source
                .contains_key(&SourceReadKey::ProvisionalContent(id))
            && !self
                .source
                .conflicts_with_completed_record(content.definition())
            && content.publication.closes_shape(shape))
        .then_some(proof)
    }

    /// Recover the authenticated frozen prefix's writer proof for a child's
    /// lexical facet without selecting that facet as current physical data.
    pub(super) fn frozen_content_provenance(
        &self,
        retained: &SourceReads,
        read: &SourceRead,
        facets: &MemberFacets,
    ) -> Option<&SourceRead> {
        let id = read.aggregate_id();
        let key = SourceReadKey::Content(id);
        let selected @ SourceRead::Content(content) = self.source.get(&key)? else {
            return None;
        };
        if !retained
            .get(&key)
            .is_some_and(|original| original.same_facet(selected))
            || self.conflicts_with_completed_record(content.definition())
        {
            return None;
        }
        let publication = &content.publication;
        let proves_read = match read {
            SourceRead::SelectedShape(shape) => {
                publication.closes_shape(shape)
                    && self.source.get(&SourceReadKey::SelectedShape(id)).is_none_or(|old|
                        matches!(old, SourceRead::SelectedShape(selected) if selected.same_issuance(shape)))
                    && facets
                        .selected_shape(id)
                        .is_none_or(|other| other.same_issuance(shape))
            }
            SourceRead::SelectedNamespace(namespace) => {
                publication.is_committed()
                    && publication.0.checked_shape.as_ref().is_some_and(|shape| {
                        shape.owner_id() == namespace.owner_id() && shape.uses_namespace(namespace)
                    })
                    && facets
                        .selected_namespace(id)
                        .is_none_or(|other| other.same_selection(namespace))
            }
            _ => false,
        };
        proves_read.then_some(selected)
    }

    /// A scoped receiver may retain a Namespace as provenance of its exact completed Content.
    pub(super) fn scoped_namespace_provenance(
        &self,
        retained: &SourceReads,
        read: &SourceRead,
        facets: &MemberFacets,
    ) -> Option<&SourceRead> {
        let SourceRead::SelectedNamespace(_) = read else {
            return None;
        };
        let proof = self.frozen_content_provenance(retained, read, facets)?;
        let SourceRead::Content(content) = proof else {
            return None;
        };
        Arc::ptr_eq(self.get(&read.aggregate_id())?, content.definition()).then_some(proof)
    }

    /// A scoped observation can repeat an inherited lexical Shape along with
    /// the very Content that closed it. Ambient Content, including a writer
    /// supplied only by an earlier operand, does not grant this observation.
    pub(super) fn repeats_scoped_shape_pair(
        &self,
        retained: &SemanticInputReceipt,
        incoming: &SourceReads,
        read: &SourceRead,
        facets: &MemberFacets,
    ) -> bool {
        let SourceRead::SelectedShape(shape) = read else {
            return false;
        };
        let id = shape.definition().id;
        let shape_key = SourceReadKey::SelectedShape(id);
        if self.contains_key(&id)
            || self
                .source
                .contains_key(&SourceReadKey::ProvisionalContent(id))
            || self.source.contains_key(&SourceReadKey::ImageAggregate(id))
            || !self.source.contains_key(&shape_key)
        {
            return false;
        }
        // Check the incoming pair against the actual scope pins and admitted
        // facet. A partial observation prefix need not yet contain that pair,
        // but cannot replace a different selection it already made.
        let Some(writer @ SourceRead::Content(content)) =
            self.frozen_content_provenance(incoming, read, facets)
        else {
            return false;
        };
        retained.source_members.get(&shape_key).is_none_or(|old|
            matches!(old, SourceRead::SelectedShape(pinned) if pinned.same_issuance(shape)))
            && retained.source_members.get(&SourceReadKey::SelectedNamespace(id)).is_none_or(|old|
                matches!(old, SourceRead::SelectedNamespace(names) if shape.uses_namespace(names)))
            && retained.source_members.get(&SourceReadKey::Content(id)).is_none_or(|old| old.same_facet(writer))
            && !retained.source_members.conflicts_with_completed_record(content.definition())
            && retained.aggregates.binary_search_by_key(&id, |(key, _)| *key).is_err()
    }

    pub(super) fn image_aggregate(
        &self,
        id: AggregateId,
        source: &Arc<SemanticStoresImage>,
    ) -> Option<&Arc<AggregateDef>> {
        let Some(SourceRead::ImageAggregate(read)) =
            self.source.get(&SourceReadKey::ImageAggregate(id))
        else {
            return None;
        };
        Arc::ptr_eq(&read.source, source).then_some(&read.definition)
    }

    pub(super) fn receipt_records(&self) -> AggregateReadReceiptRecords {
        let source = self.source.clone();
        let mut whole = self.whole.clone();
        for read in source.values() {
            for id in read.superseded_aggregate_ids() {
                if whole
                    .get(&id)
                    .is_some_and(|record| read.supersedes_aggregate(id, record))
                {
                    whole.remove(&id);
                }
            }
        }
        (source, whole.into_iter().collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SourceReadKey {
    SelectedShape(AggregateId),
    SelectedNamespace(AggregateId),
    SelectedMemberType(AggregateId, Option<AggregateMemberId>),
    Namespace(AggregateId),
    Content(AggregateId),
    ProvisionalContent(AggregateId),
    ImageAggregate(AggregateId),
    Member(AggregateId, AggregateMemberId),
}

#[derive(Clone, Debug)]
pub(super) struct ImageAggregateRead {
    source: Arc<SemanticStoresImage>,
    definition: Arc<AggregateDef>,
}

#[derive(Clone, Debug)]
pub(super) struct SourceContentReadReceipt {
    publication: PublishedSourceMembers,
}

impl SourceContentReadReceipt {
    pub(super) fn publication(&self) -> &PublishedSourceMembers {
        &self.publication
    }

    fn covers_aggregate(&self, aggregate: AggregateId, previous: &AggregateDef) -> bool {
        if !self.is_committed() {
            return false;
        }
        if aggregate == self.aggregate_id()
            && previous.source_complete
            && !std::ptr::eq(self.definition().as_ref(), previous)
        {
            return false;
        }
        let own = aggregate == self.aggregate_id()
            && (std::ptr::eq(self.definition().as_ref(), previous)
                || (!previous.source_complete
                    && self.publication.proves_aggregate_transition(previous)));
        if own
            || self
                .publication
                .0
                .inputs
                .aggregates
                .get(&aggregate)
                .is_some_and(|input| std::ptr::eq(input.as_ref(), previous))
            || self.publication.0.coverage.contains(aggregate, previous)
        {
            return true;
        }
        match self.publication.0.selected_aggregates.get(&aggregate) {
            Some(crate::aggregates::SelectedAggregateRecord::Content(content)) => {
                SourceContentReadReceipt {
                    publication: content.clone(),
                }
                .covers_aggregate(aggregate, previous)
            },
            Some(crate::aggregates::SelectedAggregateRecord::Image(_))
            | Some(crate::aggregates::SelectedAggregateRecord::Pinned(_))
            | Some(crate::aggregates::SelectedAggregateRecord::Provisional(_))
            | Some(crate::aggregates::SelectedAggregateRecord::Shape(_))
            | None => false,
        }
    }

    fn same_read(&self, other: &Self) -> bool {
        self.publication.same_publication(&other.publication)
    }

    pub(super) fn aggregate_id(&self) -> AggregateId {
        self.publication.aggregate_id()
    }

    pub(super) fn definition(&self) -> &Arc<AggregateDef> {
        self.publication.definition()
    }

    pub(super) fn is_committed(&self) -> bool {
        self.publication.is_committed()
    }

    fn belongs_to_owner(&self, owner: SemanticStoreOwnerId) -> bool {
        self.publication.namespace().owner == owner
    }

    fn authenticates_image(
        &self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> bool {
        self.publication.authenticates_image(source, facets)
    }

    fn refresh_for_image(
        &self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> Result<Self, SemanticInputError> {
        if !self.authenticates_image(source, facets) {
            return Err(SemanticInputError::ChangedAggregate(self.aggregate_id()));
        }
        Ok(self.clone())
    }
}

#[derive(Clone, Debug)]
pub(super) enum SourceRead {
    SelectedShape(super::SelectedMemberShape),
    SelectedNamespace(super::SelectedMemberNamespace),
    SelectedMemberType(super::SelectedMemberType),
    Namespace(SourceMemberNamespaceRead),
    Content(SourceContentReadReceipt),
    ProvisionalContent(ProvisionalSourceContent),
    ImageAggregate(ImageAggregateRead),
    Member(ResolvedSourceMember),
}

impl SourceRead {
    fn installed_image_record(read: &ImageAggregateRead) -> bool {
        read.definition.source_complete
            && read
                .source
                .aggregates()
                .get(read.definition.id)
                .is_some_and(|record| Arc::ptr_eq(record, &read.definition))
    }

    fn committed_version(&self) -> Option<std::num::NonZeroU64> {
        match self {
            Self::Namespace(read) => read.namespace.publication.commit_revision.get(),
            Self::Content(read) => read.publication.0.commit_revision.get(),
            Self::Member(read) => match &read.origin {
                SourceMemberOrigin::Namespace => {
                    read.namespace.namespace.publication.commit_revision.get()
                },
                SourceMemberOrigin::Completion(slot) => slot.stamp().get(),
            },
            _ => None,
        }
    }

    /// Only published facts may be compared without their issuing image.
    pub(super) fn is_committed_facet(&self) -> bool {
        match self {
            Self::ImageAggregate(read) => Self::installed_image_record(read),
            read => read.committed_version().is_some(),
        }
    }

    /// Once the owner commits a facet, its process-wide publication stamp,
    /// not the snapshot allocation that exposed it, identifies its answer.
    /// Callers compare reads at the same `SourceReadKey` and store owner.
    /// Uncommitted candidates still need their issuing proof for replay.
    pub(super) fn same_facet(&self, other: &Self) -> bool {
        if let (Self::ImageAggregate(left), Self::ImageAggregate(right)) = (self, other) {
            // The installed immutable record is a whole-record publication.
            // Its row must be authenticated in both images; a retained helper
            // that was not installed still needs the exact issuing image.
            return Arc::ptr_eq(&left.definition, &right.definition)
                && match (
                    Self::installed_image_record(left),
                    Self::installed_image_record(right),
                ) {
                    (true, true) => {
                        left.source.owner_id() == right.source.owner_id()
                            && left.source.universe_id() == right.source.universe_id()
                    },
                    (false, false) => Arc::ptr_eq(&left.source, &right.source),
                    _ => false,
                };
        }
        match (self.committed_version(), other.committed_version()) {
            (Some(left), Some(right)) => left == right,
            (None, None) => self.same_read(other),
            _ => false,
        }
    }

    /// The exact Content product carried by this admitted read.
    pub(super) fn content_publication(&self) -> Option<&PublishedSourceMembers> {
        match self {
            Self::Content(content) => Some(&content.publication),
            _ => None,
        }
    }

    pub(super) fn image_aggregate(
        source: Arc<SemanticStoresImage>,
        definition: Arc<AggregateDef>,
    ) -> Self {
        Self::ImageAggregate(ImageAggregateRead { source, definition })
    }

    fn same_read(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::SelectedNamespace(left), Self::SelectedNamespace(right)) => {
                left.same_selection(right)
            },
            (Self::SelectedMemberType(left), Self::SelectedMemberType(right)) => {
                left.same_selection(right)
            },
            (Self::SelectedShape(left), Self::SelectedShape(right)) => left.same_issuance(right),
            (Self::Namespace(left), Self::Namespace(right)) => {
                Arc::ptr_eq(&left.source, &right.source)
                    && left.namespace.same_publication(&right.namespace)
            },
            (Self::Content(left), Self::Content(right)) => left.same_read(right),
            (Self::ProvisionalContent(left), Self::ProvisionalContent(right)) => {
                left.namespace == right.namespace
                    && Arc::ptr_eq(&left.definition, &right.definition)
            },
            (Self::ImageAggregate(left), Self::ImageAggregate(right)) => {
                Arc::ptr_eq(&left.source, &right.source)
                    && Arc::ptr_eq(&left.definition, &right.definition)
            },
            (Self::Member(left), Self::Member(right)) => left.same_read(right),
            _ => false,
        }
    }

    pub(super) fn aggregate_id(&self) -> AggregateId {
        match self {
            Self::SelectedNamespace(read) => read.definition().id,
            Self::SelectedMemberType(read) => read.namespace().definition().id,
            Self::SelectedShape(read) => read.definition().id,
            Self::Namespace(read) => read.aggregate_id(),
            Self::Content(read) => read.aggregate_id(),
            Self::ProvisionalContent(read) => read.aggregate_id(),
            Self::ImageAggregate(read) => read.definition.id,
            Self::Member(read) => read.aggregate_id(),
        }
    }

    pub(super) fn superseded_aggregate_ids(&self) -> impl Iterator<Item = AggregateId> + '_ {
        let (own, content) = match self {
            Self::SelectedNamespace(_) | Self::SelectedMemberType(_) => (None, None),
            Self::SelectedShape(shape) => (Some(shape.definition().id), None),
            Self::Content(content) => (Some(content.aggregate_id()), Some(&content.publication)),
            Self::ProvisionalContent(content) => (Some(content.aggregate_id()), None),
            Self::ImageAggregate(content) => (Some(content.definition.id), None),
            Self::Namespace(_) | Self::Member(_) => (None, None),
        };
        own.into_iter().chain(
            content
                .into_iter()
                .flat_map(|content| content.0.inputs.aggregates.keys().copied()),
        )
    }

    pub(super) fn supersedes_aggregate(
        &self,
        aggregate: AggregateId,
        previous: &AggregateDef,
    ) -> bool {
        match self {
            Self::SelectedNamespace(_) | Self::SelectedMemberType(_) => false,
            Self::SelectedShape(shape) => {
                shape.definition().id == aggregate
                    && std::ptr::eq(shape.definition().as_ref(), previous)
            },
            Self::Content(content) => content.covers_aggregate(aggregate, previous),
            Self::Namespace(_) => false,
            Self::ProvisionalContent(content) => {
                content.aggregate_id() == aggregate
                    && std::ptr::eq(content.definition.as_ref(), previous)
            },
            Self::ImageAggregate(content) => {
                content.definition.id == aggregate
                    && std::ptr::eq(content.definition.as_ref(), previous)
            },
            Self::Member(member) => {
                member.aggregate_id() == aggregate && member.proves_aggregate_transition(previous)
            },
        }
    }

    pub(super) fn authenticate_live(
        &self,
        state: &StoreState,
        owner: SemanticStoreOwnerId,
    ) -> Result<(), SemanticInputError> {
        let selected_owner = match self {
            Self::SelectedShape(shape) => Some(shape.owner_id()),
            Self::SelectedNamespace(namespace) => Some(namespace.owner_id()),
            Self::SelectedMemberType(member) => Some(member.namespace().owner_id()),
            _ => None,
        };
        if selected_owner.is_some_and(|selected| selected != owner) {
            return Err(SemanticInputError::DifferentOwner);
        }
        if let Self::Content(content) = self
            && !content.belongs_to_owner(owner)
        {
            return Err(SemanticInputError::DifferentOwner);
        }
        let id = self.aggregate_id();
        let definition = state
            .stores
            .aggregates
            .get(id)
            .ok_or(SemanticInputError::MissingAggregate(id))?;
        let namespace_matches = match self {
            Self::SelectedNamespace(namespace) => {
                namespace.owner_id() == owner
                    && namespace.definition().key == definition.key
                    && namespace.definition().source == definition.source
            },
            Self::SelectedMemberType(member) => {
                member.namespace().owner_id() == owner
                    && member.namespace().definition().key == definition.key
                    && member.namespace().definition().source == definition.source
            },
            Self::SelectedShape(shape) => {
                shape.definition().key == definition.key
                    && shape.definition().source == definition.source
            },
            Self::Namespace(read) => {
                read.namespace.owner == owner
                    && live_namespace_succeeds(state, read.namespace.definition(), definition)
            },
            Self::Content(content) => {
                same_source_identity(content.publication.namespace().definition(), definition)
            },
            Self::ProvisionalContent(content) => {
                let candidate = content.definition.as_ref();
                let active = state.aggregate_claims.get(&id).is_some_and(Option::is_some);
                content.namespace.namespace.owner == owner
                    && candidate.id == id
                    && candidate.source_complete
                    && candidate.source.is_some()
                    && candidate.instance_state().is_none()
                    && candidate.parameters.is_empty()
                    && matches!(
                        candidate.key.kind,
                        crate::AggregateKind::Struct | crate::AggregateKind::Union
                    )
                    && same_source_identity(content.namespace.definition(), definition)
                    && same_source_identity(candidate, definition)
                    && (if definition.source_complete {
                        Arc::ptr_eq(&content.definition, definition)
                    } else {
                        active
                    })
            },
            Self::ImageAggregate(content) => {
                content.source.owner_id() == owner
                    && same_source_identity(&content.definition, definition)
            },
            Self::Member(member) => {
                member.namespace.namespace.owner == owner
                    && live_namespace_succeeds(
                        state,
                        member.namespace.namespace.definition(),
                        definition,
                    )
            },
        };
        if !namespace_matches {
            return Err(SemanticInputError::ChangedAggregateIdentity(id));
        }
        if let Self::Content(content) = self
            && !content.is_committed()
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        if let Self::Content(content) = self
            && definition.source_complete
            && !Arc::ptr_eq(definition, content.definition())
            && !live_namespace_succeeds(state, content.definition(), definition)
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        match self {
            Self::SelectedNamespace(namespace) => {
                for inputs in
                    std::iter::once(namespace.required_inputs()).chain(namespace.selected_inputs())
                {
                    super::authenticate_selected_records(state, owner, inputs)?;
                }
            },
            Self::SelectedMemberType(member) => {
                Self::SelectedNamespace(member.namespace().clone())
                    .authenticate_live(state, owner)?;
                for inputs in
                    std::iter::once(member.required_inputs()).chain(member.selected_inputs())
                {
                    super::authenticate_selected_records(state, owner, inputs)?;
                }
            },
            Self::SelectedShape(shape) => {
                for inputs in
                    std::iter::once(shape.required_inputs()).chain(shape.selected_inputs())
                {
                    super::authenticate_selected_records(state, owner, inputs)?;
                }
            },
            Self::Namespace(_) => {},
            Self::Content(content) => {
                if content
                    .publication
                    .0
                    .inputs
                    .provisional_aggregates
                    .iter()
                    .any(|id| *id != content.aggregate_id())
                {
                    super::authenticate_selected_records(
                        state,
                        owner,
                        &content.publication.0.selected,
                    )?;
                }
                let authentication = content
                    .publication
                    .0
                    .inputs
                    .authenticate_retained_source_content(
                        &state.stores.aggregates,
                        &state.stores.types,
                        &state.stores.constants,
                        &content.publication.0.selected_aggregates,
                    );
                authentication.map_err(|reason| match reason {
                    AggregateFinalizationInputReason::SelectedAggregateChanged(id) => {
                        SemanticInputError::ChangedAggregate(id)
                    },
                    _ => SemanticInputError::ChangedAggregate(content.aggregate_id()),
                })?;
            },
            Self::ProvisionalContent(_) => {},
            // The value came from the immutable image; live checks above only
            // establish that its source identity still belongs to this owner.
            Self::ImageAggregate(_) => {},
            Self::Member(member) => {
                let current_type = match field_type_for_identity(definition, member.member)? {
                    crate::FieldTypeSpec::Known(ty) => Some(ty),
                    crate::FieldTypeSpec::InferFromDefault(_)
                    | crate::FieldTypeSpec::AwaitingOwner => None,
                };
                if current_type != Some(member.ty) {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
            },
        }
        Ok(())
    }

    pub(super) fn authenticate_image(
        &self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> Result<(), SemanticInputError> {
        let valid = match self {
            Self::SelectedNamespace(namespace) => {
                namespace.owner_id() == source.owner_id()
                    && facets
                        .selected_namespace(namespace.definition().id)
                        .is_some_and(|selected| selected.same_selection(namespace))
            },
            Self::SelectedMemberType(member) => facets
                .selected_member_type(member.namespace().definition().id, member.member())
                .is_some_and(|selected| selected.same_selection(member)),
            Self::SelectedShape(shape) => {
                shape.owner_id() == source.owner_id()
                    && facets
                        .selected_shape(shape.definition().id)
                        .is_some_and(|selected| selected.same_issuance(shape))
            },
            Self::Namespace(read) => read.authenticates_selection(source, facets),
            Self::Member(member) => {
                member.namespace.authenticates_selection(source, facets)
                    && match &member.origin {
                        SourceMemberOrigin::Namespace => true,
                        SourceMemberOrigin::Completion(publication) => facets
                            .completed_member(member.aggregate_id(), member.member)?
                            .is_some_and(|selected| selected.same_publication(publication)),
                    }
            },
            Self::Content(content) => content.authenticates_image(source, facets),
            Self::ProvisionalContent(content) => {
                Arc::ptr_eq(source, &content.namespace.source)
                    && same_source_identity(content.namespace.definition(), &content.definition)
                    && facets
                        .namespace(content.aggregate_id())
                        .is_some_and(|namespace| {
                            namespace.same_publication(&content.namespace.namespace)
                        })
            },
            // Nested reads retain their immutable revision as this construction advances.
            Self::ImageAggregate(read) => {
                source.owner_id() == read.source.owner_id()
                    && source.universe_id() == read.source.universe_id()
            },
        };
        if valid {
            Ok(())
        } else {
            Err(SemanticInputError::ChangedAggregate(self.aggregate_id()))
        }
    }

    pub(super) fn refresh_for_image(
        &self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> Result<Self, SemanticInputError> {
        match self {
            Self::SelectedShape(_) | Self::SelectedNamespace(_) | Self::SelectedMemberType(_) => {
                self.authenticate_image(source, facets)?;
                Ok(self.clone())
            },
            Self::Namespace(read) => {
                let Some(namespace) = facets.namespace(read.aggregate_id()) else {
                    return Err(SemanticInputError::ChangedAggregate(self.aggregate_id()));
                };
                let same_universe = source.owner_id() == read.source.owner_id()
                    && source.universe_id() == read.source.universe_id();
                let same_publication = namespace.same_publication(&read.namespace);
                let matches_source_identity = source
                    .aggregates()
                    .get(read.aggregate_id())
                    .is_none_or(|definition| {
                        same_source_identity(definition, namespace.definition())
                    });
                let committed = namespace.is_committed();
                if !same_universe || !same_publication || !matches_source_identity || !committed {
                    return Err(SemanticInputError::ChangedAggregate(self.aggregate_id()));
                }
                let refreshed = Self::Namespace(SourceMemberNamespaceRead {
                    namespace: namespace.clone(),
                    source: Arc::clone(source),
                });
                refreshed.authenticate_image(source, facets)?;
                Ok(refreshed)
            },
            Self::Content(content) => Ok(Self::Content(content.refresh_for_image(source, facets)?)),
            Self::ProvisionalContent(content) => {
                let Self::Namespace(namespace) =
                    Self::Namespace(content.namespace.clone()).refresh_for_image(source, facets)?
                else {
                    unreachable!("namespace refresh preserves its variant");
                };
                let read = Self::ProvisionalContent(ProvisionalSourceContent {
                    namespace,
                    definition: Arc::clone(&content.definition),
                });
                read.authenticate_image(source, facets)?;
                Ok(read)
            },
            Self::Member(member) => {
                let Self::Namespace(namespace) =
                    Self::Namespace(member.namespace.clone()).refresh_for_image(source, facets)?
                else {
                    unreachable!("namespace refresh preserves its variant");
                };
                let mut refreshed = member.clone();
                refreshed.namespace = namespace;
                let read = Self::Member(refreshed);
                read.authenticate_image(source, facets)?;
                Ok(read)
            },
            _ => {
                self.authenticate_image(source, facets)?;
                Ok(self.clone())
            },
        }
    }
}

fn live_namespace_succeeds(
    state: &StoreState,
    previous: &Arc<AggregateDef>,
    current: &Arc<AggregateDef>,
) -> bool {
    if Arc::ptr_eq(previous, current) {
        return true;
    }
    let Some(publications) = state.source_publications.get(&previous.id) else {
        return false;
    };
    let mut reached = vec![Arc::clone(previous)];
    for transition in publications {
        let publication = match transition {
            super::member_shapes::SourcePublicationTransition::Checked(publication) => publication,
            super::member_shapes::SourcePublicationTransition::Composition {
                before,
                definition,
                shape,
            } => {
                if reached.iter().any(|record| Arc::ptr_eq(record, before))
                    && shape.definition().same_member_shape(definition)
                {
                    if Arc::ptr_eq(definition, current) {
                        return true;
                    }
                    reached.push(Arc::clone(definition));
                }
                continue;
            },
        };
        let (definition, proven) = match publication {
            SourceMemberPublication::Slot(member) => (
                &member.definition,
                reached
                    .iter()
                    .any(|record| member.proves_aggregate_transition(record)),
            ),
            SourceMemberPublication::Members(content)
            | SourceMemberPublication::ClosedMembers(content) => (
                content.definition(),
                reached
                    .iter()
                    .any(|record| content.proves_aggregate_transition(record)),
            ),
            SourceMemberPublication::Namespace(_) => continue,
        };
        if proven {
            if Arc::ptr_eq(definition, current) {
                return true;
            }
            reached.push(Arc::clone(definition));
        }
    }
    false
}

fn selected_aggregate_records(
    receipt: &SemanticInputReceipt,
    store: &AggregateStore,
) -> Result<BTreeMap<AggregateId, crate::aggregates::SelectedAggregateRecord>, SemanticInputError> {
    project_selected_aggregate_records(receipt, AggregateRecordProjection::Full(store))
}

enum AggregateRecordProjection<'a, 'image> {
    Full(&'a AggregateStore),
    WholeValues(&'a SemanticImageRecords<'image>),
}

fn project_selected_aggregate_records(
    receipt: &SemanticInputReceipt,
    mode: AggregateRecordProjection<'_, '_>,
) -> Result<BTreeMap<AggregateId, crate::aggregates::SelectedAggregateRecord>, SemanticInputError> {
    let mut selected = BTreeMap::new();
    for (id, definition) in &receipt.aggregates {
        insert_selected_aggregate_record(
            &mut selected,
            *id,
            crate::aggregates::SelectedAggregateRecord::Pinned(Arc::clone(definition)),
        )?;
    }
    for (key, read) in &receipt.source_members {
        let selection = match (key, read) {
            (SourceReadKey::SelectedShape(id), SourceRead::SelectedShape(shape))
                if let AggregateRecordProjection::Full(store) = mode =>
            {
                // Keep both reads in the receipt; a Shape that actually
                // produced the completed record is not a second Content input.
                if matches!(receipt.source_members.get(&SourceReadKey::Content(*id)),
                    Some(SourceRead::Content(content)) if content.publication.closes_shape(shape))
                    || matches!(selected.get(id), Some(crate::aggregates::SelectedAggregateRecord::Pinned(pin))
                    if store.installed_composition(*id).is_some_and(|proof| {
                        Arc::ptr_eq(pin, proof.definition()) && proof.completes(shape)
                    }))
                {
                    continue;
                }
                Some((
                    *id,
                    crate::aggregates::SelectedAggregateRecord::Shape(Box::new(shape.clone())),
                ))
            },
            (SourceReadKey::Content(id), SourceRead::Content(content))
                if content.is_committed()
                    && let AggregateRecordProjection::WholeValues(records) = mode
                    && matches!(selected.get(id), Some(crate::aggregates::SelectedAggregateRecord::Pinned(pin))
                        if records.authenticates_composed_value_edges(receipt, pin, content.publication())) =>
            {
                continue;
            },
            (SourceReadKey::Content(id), SourceRead::Content(content)) => Some((
                *id,
                crate::aggregates::SelectedAggregateRecord::Content(content.publication.clone()),
            )),
            (SourceReadKey::ProvisionalContent(id), SourceRead::ProvisionalContent(content)) => {
                Some((
                    *id,
                    crate::aggregates::SelectedAggregateRecord::Provisional(Arc::clone(
                        &content.definition,
                    )),
                ))
            },
            (SourceReadKey::ImageAggregate(id), SourceRead::ImageAggregate(image)) => Some((
                *id,
                crate::aggregates::SelectedAggregateRecord::Image(Arc::clone(&image.definition)),
            )),
            _ => None,
        };
        if let Some((id, selection)) = selection {
            insert_selected_aggregate_record(&mut selected, id, selection)?;
        }
    }
    Ok(selected)
}

fn insert_selected_aggregate_record(
    selected: &mut BTreeMap<AggregateId, crate::aggregates::SelectedAggregateRecord>,
    aggregate: AggregateId,
    incoming: crate::aggregates::SelectedAggregateRecord,
) -> Result<(), SemanticInputError> {
    if let Some(previous) = selected.get(&aggregate) {
        let previous_definition = previous.definition();
        let incoming_definition = incoming.definition();
        if !Arc::ptr_eq(previous_definition, incoming_definition) {
            match (previous, &incoming) {
                (
                    crate::aggregates::SelectedAggregateRecord::Content(publication),
                    crate::aggregates::SelectedAggregateRecord::Pinned(_)
                    | crate::aggregates::SelectedAggregateRecord::Image(_),
                ) if publication.proves_aggregate_transition(incoming_definition.as_ref()) => {
                    return Ok(());
                },
                (
                    crate::aggregates::SelectedAggregateRecord::Pinned(previous)
                    | crate::aggregates::SelectedAggregateRecord::Image(previous),
                    crate::aggregates::SelectedAggregateRecord::Content(publication),
                ) if publication.proves_aggregate_transition(previous.as_ref()) => {
                    selected.insert(aggregate, incoming);
                    return Ok(());
                },
                (
                    crate::aggregates::SelectedAggregateRecord::Pinned(previous),
                    crate::aggregates::SelectedAggregateRecord::Provisional(provisional),
                ) if same_source_identity(previous, provisional) => return Ok(()),
                (
                    crate::aggregates::SelectedAggregateRecord::Provisional(provisional),
                    crate::aggregates::SelectedAggregateRecord::Pinned(_),
                ) if same_source_identity(provisional, incoming_definition) => {
                    selected.insert(aggregate, incoming);
                    return Ok(());
                },
                _ => {},
            }
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        if matches!(
            previous,
            crate::aggregates::SelectedAggregateRecord::Pinned(_)
        ) && !matches!(
            &incoming,
            crate::aggregates::SelectedAggregateRecord::Pinned(_)
        ) {
            selected.insert(aggregate, incoming);
        }
    } else {
        selected.insert(aggregate, incoming);
    }
    Ok(())
}

pub(super) struct PreparedSourceReads {
    pub(super) removals: BTreeSet<SourceReadKey>,
    pub(super) additions: BTreeMap<SourceReadKey, SourceRead>,
}

pub(super) fn prepare_source_reads(
    current: &BTreeMap<SourceReadKey, SourceRead>,
    incoming: &BTreeMap<SourceReadKey, SourceRead>,
) -> Result<PreparedSourceReads, SemanticInputError> {
    let mut prepared = PreparedSourceReads {
        removals: BTreeSet::new(),
        additions: BTreeMap::new(),
    };
    let first = AggregateId(0);
    let last = AggregateId(u32::MAX);
    let content_range = SourceReadKey::Content(first)..=SourceReadKey::Content(last);
    let content = current
        .range(content_range.clone())
        .chain(incoming.range(content_range));
    // Normalize both sides before comparing image wrappers: separate snapshots
    // can expose the same allocation, and a retained Content can commit after
    // the receipt was issued. Only absence of Content rules out supersession.
    let has_content = content.clone().next().is_some();
    let image_is_superseded = |read: &SourceRead| {
        let SourceRead::ImageAggregate(image) = read else {
            return false;
        };
        content.clone().any(|(_, content)| {
            content.supersedes_aggregate(image.definition.id, &image.definition)
        })
    };
    if has_content {
        for (key, read) in current
            .range(SourceReadKey::ImageAggregate(first)..=SourceReadKey::ImageAggregate(last))
        {
            if image_is_superseded(read) {
                prepared.removals.insert(*key);
            }
        }
    }
    for (key, read) in incoming {
        if has_content && image_is_superseded(read) {
            continue;
        }
        if let Some(previous) = current.get(key) {
            if previous.same_facet(read) {
                continue;
            }
            if let (SourceRead::Member(previous_member), SourceRead::Member(next_member)) =
                (previous, read)
                && previous_member.member == next_member.member
                && previous_member
                    .namespace
                    .namespace
                    .same_publication(&next_member.namespace.namespace)
                && next_member.origin.completion().is_some_and(|publication| {
                    publication.proves_aggregate_transition(previous_member.namespace.definition())
                })
            {
                prepared.additions.insert(*key, read.clone());
                continue;
            }
            return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
        }
        // Allocation equality also implies equal aggregate IDs. Cross-ID
        // coverage was handled above; only the opposite facet for this ID can
        // now conflict, including when Content is not yet committed.
        match read {
            SourceRead::Content(content) => {
                let image_key = SourceReadKey::ImageAggregate(content.aggregate_id());
                if let Some(SourceRead::ImageAggregate(image)) = current.get(&image_key)
                    && !prepared.removals.contains(&image_key)
                    && !Arc::ptr_eq(content.definition(), &image.definition)
                {
                    return Err(SemanticInputError::ChangedAggregate(content.aggregate_id()));
                }
            },
            SourceRead::ImageAggregate(image) => {
                let id = image.definition.id;
                if let Some(SourceRead::Content(content)) = current.get(&SourceReadKey::Content(id))
                {
                    if Arc::ptr_eq(content.definition(), &image.definition) {
                        continue;
                    }
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
            },
            _ => {},
        }
        prepared.additions.insert(*key, read.clone());
    }
    Ok(prepared)
}

#[derive(Clone, Debug)]
pub struct PublishedSourceNamespace {
    owner: SemanticStoreOwnerId,
    publication: Arc<SourceNamespacePublication>,
}

/// A stamp belongs to the immutable proof, not to the cloneable aggregate
/// payload it authenticates. Cloning a public handle shares its proof. A
/// detached copy of the proof itself has no publication authority.
#[derive(Default, Debug)]
struct PublicationStamp(std::sync::OnceLock<std::num::NonZeroU64>);

impl PublicationStamp {
    fn get(&self) -> Option<std::num::NonZeroU64> {
        self.0.get().copied()
    }

    fn commit(&self, revision: u64) {
        self.0
            .set(std::num::NonZeroU64::new(revision).expect("owner-issued revision"))
            .expect("publication committed twice");
    }
}

// Private test controls deliberately detach equal payloads from their issuer.
#[cfg(test)]
impl Clone for PublicationStamp {
    fn clone(&self) -> Self {
        Self::default()
    }
}

#[derive(Debug)]
struct SourceNamespacePublication {
    claim: AggregateClaimId,
    // Keep the issuer's exact pre-namespace allocation so content completion
    // can authenticate readers that selected the source before namespace closure.
    predecessor: Arc<AggregateDef>,
    definition: Arc<AggregateDef>,
    commit_revision: PublicationStamp,
}

impl PublishedSourceNamespace {
    pub fn aggregate_id(&self) -> AggregateId {
        self.publication.definition.id
    }

    pub fn source(&self) -> crate::AggregateSourceId {
        self.publication
            .definition
            .source
            .expect("published source namespace")
    }

    pub(crate) fn definition(&self) -> &Arc<AggregateDef> {
        &self.publication.definition
    }

    pub(super) fn preserves_shape_members(
        &self,
        record: &Arc<AggregateDef>,
        owner: &SemanticStoreOwner,
    ) -> bool {
        Arc::ptr_eq(self.definition(), record)
            || preserve_ready_members(self.definition(), record, &owner.read(), true).is_ok()
    }

    pub fn same_publication(&self, other: &Self) -> bool {
        self.owner == other.owner && Arc::ptr_eq(&self.publication, &other.publication)
    }

    fn is_committed(&self) -> bool {
        self.publication.commit_revision.get().is_some()
    }

    fn mark_committed(&self, revision: u64) {
        self.publication.commit_revision.commit(revision);
    }
}

#[derive(Clone, Debug)]
pub struct SourceMemberNamespaceRead {
    namespace: PublishedSourceNamespace,
    source: Arc<SemanticStoresImage>,
}

impl SourceMemberNamespaceRead {
    pub fn aggregate_id(&self) -> AggregateId {
        self.namespace.aggregate_id()
    }

    pub fn source(&self) -> crate::AggregateSourceId {
        self.namespace.source()
    }

    /// Look up a declaration in this exact published namespace without
    /// selecting the aggregate's physical member shape or defaults.
    pub fn associated_declaration(
        &self,
        name: &str,
    ) -> Result<Option<&crate::AggregateDeclaration>, crate::AssociatedDeclarationLookupError> {
        self.definition().associated_declaration(name)
    }

    /// Whether this read selected the exact issued namespace publication.
    pub fn selects_publication(&self, publication: &PublishedSourceNamespace) -> bool {
        self.namespace.same_publication(publication)
    }

    pub(crate) fn definition(&self) -> &Arc<AggregateDef> {
        self.namespace.definition()
    }

    fn authenticates_selection(
        &self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> bool {
        let Some(installed) = facets.namespace(self.aggregate_id()) else {
            return false;
        };
        if source.owner_id() != self.source.owner_id()
            || source.universe_id() != self.source.universe_id()
            || !source
                .aggregates()
                .get(self.aggregate_id())
                .is_none_or(|definition| same_source_identity(definition, installed.definition()))
        {
            return false;
        }
        match (
            installed.publication.commit_revision.get(),
            self.namespace.publication.commit_revision.get(),
        ) {
            (Some(current), Some(original)) => current == original,
            (None, None) => {
                Arc::ptr_eq(source, &self.source) && installed.same_publication(&self.namespace)
            },
            _ => false,
        }
    }

    pub(super) fn from_frozen(
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
        aggregate: AggregateId,
    ) -> Option<Self> {
        facets.namespace(aggregate).map(|namespace| Self {
            namespace: namespace.clone(),
            source: Arc::clone(source),
        })
    }
}

impl PartialEq for SourceMemberNamespaceRead {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.source, &other.source)
            && self.namespace.same_publication(&other.namespace)
    }
}

impl Eq for SourceMemberNamespaceRead {}

#[derive(Clone, Debug)]
pub struct PendingSourceMemberRead {
    namespace: SourceMemberNamespaceRead,
    member: AggregateMemberId,
}

impl PendingSourceMemberRead {
    pub fn aggregate_id(&self) -> AggregateId {
        self.namespace.aggregate_id()
    }

    pub fn member(&self) -> AggregateMemberId {
        self.member
    }

    pub fn namespace(&self) -> &SourceMemberNamespaceRead {
        &self.namespace
    }

    pub fn content_read(&self) -> PendingSourceContentRead {
        PendingSourceContentRead::new(self.namespace.clone())
    }
}

impl PartialEq for PendingSourceMemberRead {
    fn eq(&self, other: &Self) -> bool {
        self.member == other.member
            && Arc::ptr_eq(&self.namespace.source, &other.namespace.source)
            && self
                .namespace
                .namespace
                .same_publication(&other.namespace.namespace)
    }
}

impl Eq for PendingSourceMemberRead {}

#[derive(Clone, Debug)]
pub struct PendingSourceNamespaceRead {
    owner: SemanticStoreOwnerId,
    source: Arc<SemanticStoresImage>,
    aggregate: AggregateId,
    definition: Arc<AggregateDef>,
}

impl PendingSourceNamespaceRead {
    pub fn aggregate_id(&self) -> AggregateId {
        self.aggregate
    }

    pub fn source(&self) -> crate::AggregateSourceId {
        self.definition.source.expect("source aggregate")
    }
}

impl PartialEq for PendingSourceNamespaceRead {
    fn eq(&self, other: &Self) -> bool {
        self.owner == other.owner
            && Arc::ptr_eq(&self.source, &other.source)
            && self.aggregate == other.aggregate
            && Arc::ptr_eq(&self.definition, &other.definition)
    }
}

impl Eq for PendingSourceNamespaceRead {}

/// A publication accepted at a source-read boundary. Successor roots belong
/// to source replacement and cannot be admitted as published facts.
enum IssuedSourceRead {
    Namespace(SourceMemberNamespaceRead),
    Member(Box<ResolvedSourceMember>),
    Content(SourceContentReadReceipt),
}

impl IssuedSourceRead {
    /// Check the reader's existing pin before installing the publication through
    /// `MemberFacets::admit_selected_read`, which also checks existing facets.
    fn admit_pin(
        self,
        pins: &AggregateReadPins,
    ) -> Result<(SourceReadKey, SourceRead), SemanticInputError> {
        let (key, read, agrees) = match self {
            Self::Namespace(view) => {
                let id = view.aggregate_id();
                let agrees = pins
                    .get(&id)
                    .is_none_or(|old| same_namespace(view.definition(), old));
                (
                    SourceReadKey::Namespace(id),
                    SourceRead::Namespace(view),
                    agrees,
                )
            },
            Self::Member(member) => {
                let id = member.aggregate_id();
                let agrees = pins.get(&id).is_none_or(|old| {
                    same_namespace(member.namespace.definition(), old)
                        && (matches!(field_type_for_identity(old, member.member),
                            Ok(crate::FieldTypeSpec::Known(ty)) if ty == member.ty)
                            || member.proves_aggregate_transition(old))
                });
                (
                    SourceReadKey::Member(id, member.member),
                    SourceRead::Member(*member),
                    agrees,
                )
            },
            Self::Content(content) => {
                let id = content.aggregate_id();
                let agrees = pins.get(&id).is_none_or(|old| {
                    Arc::ptr_eq(content.definition(), old) || content.covers_aggregate(id, old)
                });
                (
                    SourceReadKey::Content(id),
                    SourceRead::Content(content),
                    agrees,
                )
            },
        };
        if !agrees {
            return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
        }
        Ok((key, read))
    }
}

#[derive(Clone, Debug)]
enum SourceMemberOrigin {
    Namespace,
    Completion(PublishedSourceMember),
}

impl SourceMemberOrigin {
    fn completion(&self) -> Option<&PublishedSourceMember> {
        match self {
            Self::Namespace => None,
            Self::Completion(publication) => Some(publication),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ResolvedSourceMember {
    namespace: SourceMemberNamespaceRead,
    member: AggregateMemberId,
    ty: TypeId,
    origin: SourceMemberOrigin,
}

impl ResolvedSourceMember {
    pub fn namespace(&self) -> &SourceMemberNamespaceRead {
        &self.namespace
    }

    pub fn aggregate_id(&self) -> AggregateId {
        self.namespace.aggregate_id()
    }

    pub fn member(&self) -> AggregateMemberId {
        self.member
    }

    pub fn ty(&self) -> TypeId {
        self.ty
    }

    fn proves_aggregate_transition(&self, previous: &AggregateDef) -> bool {
        self.origin
            .completion()
            .is_some_and(|publication| publication.proves_aggregate_transition(previous))
    }

    fn same_read(&self, other: &Self) -> bool {
        self.member == other.member
            && self.ty == other.ty
            && Arc::ptr_eq(&self.namespace.source, &other.namespace.source)
            && self
                .namespace
                .namespace
                .same_publication(&other.namespace.namespace)
            && match (&self.origin, &other.origin) {
                (SourceMemberOrigin::Namespace, SourceMemberOrigin::Namespace) => true,
                (SourceMemberOrigin::Completion(left), SourceMemberOrigin::Completion(right)) => {
                    left.same_publication(right)
                },
                (SourceMemberOrigin::Namespace, SourceMemberOrigin::Completion(_))
                | (SourceMemberOrigin::Completion(_), SourceMemberOrigin::Namespace) => false,
            }
    }

    pub(super) fn from_frozen(
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
        namespace: &SourceMemberNamespaceRead,
        member: AggregateMemberId,
        lookup: &impl Fn(TypeId) -> Option<Arc<Type>>,
        aggregate_is_resolved: &impl Fn(AggregateId) -> bool,
    ) -> Result<SourceMemberTypeRead, SemanticInputError> {
        if !namespace.authenticates_selection(source, facets) {
            return Err(SemanticInputError::DifferentImage);
        }
        let field_type = field_type_for_identity(namespace.definition(), member)?;
        let (ty, origin) =
            if let Some(publication) = facets.completed_member(namespace.aggregate_id(), member)? {
                (
                    publication.ty(),
                    SourceMemberOrigin::Completion(publication),
                )
            } else if let crate::FieldTypeSpec::Known(ty) = field_type
                && source_member_type_is_ready(lookup, aggregate_is_resolved, ty)
            {
                (ty, SourceMemberOrigin::Namespace)
            } else {
                return Ok(SourceMemberTypeRead::Pending(PendingSourceMemberRead {
                    namespace: namespace.clone(),
                    member,
                }));
            };
        Ok(SourceMemberTypeRead::Ready(Self {
            namespace: namespace.clone(),
            member,
            ty,
            origin,
        }))
    }
}

#[derive(Clone, Debug)]
pub enum SourceMemberTypeRead {
    Ready(ResolvedSourceMember),
    Pending(PendingSourceMemberRead),
}

#[derive(Clone, Debug)]
pub enum SourceNamespaceRead {
    Ready(SourceMemberNamespaceRead),
    Pending(PendingSourceNamespaceRead),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingSourceContentRead {
    source: PendingSourceContentSource,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PendingSourceContentSource {
    Namespace(SourceMemberNamespaceRead),
    Original(PendingSourceNamespaceRead),
}

impl PendingSourceContentRead {
    pub(super) fn new(namespace: SourceMemberNamespaceRead) -> Self {
        Self {
            source: PendingSourceContentSource::Namespace(namespace),
        }
    }

    pub fn aggregate_id(&self) -> AggregateId {
        match &self.source {
            PendingSourceContentSource::Namespace(namespace) => namespace.aggregate_id(),
            PendingSourceContentSource::Original(source) => source.aggregate_id(),
        }
    }

    pub fn namespace(&self) -> Option<&SourceMemberNamespaceRead> {
        match &self.source {
            PendingSourceContentSource::Namespace(namespace) => Some(namespace),
            PendingSourceContentSource::Original(_) => None,
        }
    }

    /// Whether these members complete this read's exact namespace or original root.
    /// Matching does not admit content or satisfy its semantic dependencies.
    pub fn selects_publication(&self, publication: &PublishedSourceMembers) -> bool {
        match &self.source {
            PendingSourceContentSource::Namespace(namespace) => {
                namespace.selects_publication(publication.namespace())
            },
            PendingSourceContentSource::Original(pending) => {
                pending.owner == publication.namespace().owner
                    && (Arc::ptr_eq(&pending.definition, &publication.0.root)
                        || Arc::ptr_eq(&pending.definition, publication.definition())
                        || publication.proves_aggregate_transition(&pending.definition))
                    && same_source_identity(&pending.definition, publication.definition())
            },
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProvisionalSourceContent {
    namespace: SourceMemberNamespaceRead,
    definition: Arc<AggregateDef>,
}

impl ProvisionalSourceContent {
    pub fn new(namespace: SourceMemberNamespaceRead, definition: Arc<AggregateDef>) -> Self {
        Self {
            namespace,
            definition,
        }
    }

    pub fn aggregate_id(&self) -> AggregateId {
        self.definition.id
    }

    pub(super) fn definition(&self) -> &Arc<AggregateDef> {
        &self.definition
    }
}

#[derive(Clone, Debug)]
pub enum SourceContentRead {
    NamespacePending(PendingSourceNamespaceRead),
    Pending(PendingSourceContentRead),
    Ready(Arc<AggregateDef>),
}

pub struct PreparedSourceReadAdmission<'a, T> {
    observation: Option<(super::SemanticReadObservation, SemanticInputReceipt)>,
    source: Arc<SemanticStoresImage>,
    current: StoreStateGuard<'a>,
    facets: MutexGuard<'a, MemberFacets>,
    prepared_facets: MemberFacets,
    types: MutexGuard<'a, HelperTypes>,
    constants: MutexGuard<'a, HelperConstants>,
    nominal:
        MutexGuard<'a, BTreeMap<AggregateId, (AggregateKey, Option<crate::AggregateSourceId>)>>,
    nominal_shells: MutexGuard<'a, NominalShells>,
    pins: MutexGuard<'a, AggregateReadPins>,
    // Completing a Content read advances the local reader's whole-record
    // cache. The transferable proof is the committed Content read itself.
    content_pin: Option<(AggregateId, Arc<AggregateDef>)>,
    superseded_source_reads: Vec<SourceReadKey>,
    helpers: crate::aggregates::AggregateFinalizationInputs,
    receipt: SemanticInputReceipt,
    result: T,
}

pub(super) struct SourceAdmissionBacking<'a> {
    source: &'a Arc<SemanticStoresImage>,
    member_facets: &'a Mutex<MemberFacets>,
    helper_types: &'a Mutex<HelperTypes>,
    helper_constants: &'a Mutex<HelperConstants>,
    nominal: &'a Mutex<BTreeMap<AggregateId, (AggregateKey, Option<crate::AggregateSourceId>)>>,
    nominal_shells: &'a Mutex<NominalShells>,
}

impl<T> PreparedSourceReadAdmission<'_, T> {
    pub fn receipt(&self) -> &SemanticInputReceipt {
        &self.receipt
    }

    pub fn preview_image(
        &self,
        construction: &SemanticConstruction<'_>,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticConstructionImage, SemanticInputError> {
        if selected.owner != self.receipt.owner
            || selected.image_revision != self.receipt.image_revision
        {
            return Err(SemanticInputError::DifferentImage);
        }
        let SemanticConstructionBacking::Image { owner, source, .. } = &construction.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if !Arc::ptr_eq(source, &self.source) {
            return Err(SemanticInputError::DifferentImage);
        }

        let mut helper_types = self.types.clone();
        helper_types.extend_changed(self.helpers.types.clone());
        helper_types.extend_changed(self.receipt.types.iter().cloned());
        let mut helper_constants = self.constants.clone();
        helper_constants.extend_changed(self.helpers.constants.clone());
        helper_constants.extend_changed(self.receipt.constants.iter().cloned());
        let mut nominal_shells = self.nominal_shells.clone();
        let mut nominal = self.nominal.clone();
        for (id, ..) in &selected.nominal_aggregates {
            if !nominal_shells.contains_key(id)
                && self.source.aggregates().get(*id).is_none()
                && let Some(record) = self.current.stores.aggregates.get(*id)
            {
                nominal_shells.insert_missing(*id, record);
            }
        }
        for (id, key, origin) in &self.receipt.nominal_aggregates {
            nominal.insert(*id, (key.clone(), *origin));
        }
        for (id, input) in &self.helpers.nominal {
            nominal.insert(*id, input.identity());
            if let Some(definition) = input.source_definition() {
                nominal_shells.insert_missing(*id, definition);
            }
        }
        let facets = self.prepared_facets.clone();
        let preview = SemanticConstruction {
            explicit_member_aggregate: None,
            backing: SemanticConstructionBacking::Image {
                owner: owner.clone(),
                source: Arc::clone(&self.source),
                helper_types: Arc::new(Mutex::new(helper_types)),
                helper_constants: Arc::new(Mutex::new(helper_constants)),
                nominal_shells: Arc::new(Mutex::new(nominal_shells)),
                member_facets: Arc::new(Mutex::new(facets)),
            },
            owner: self.receipt.owner,
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            // The preview freezes the exported selection exactly as the
            // committed construction would. Its cache is not that selection.
            aggregates: Arc::default(),
            nominal_aggregates: Arc::new(Mutex::new(nominal)),
        };
        preview.freeze_selected(selected)
    }

    pub fn commit(mut self) -> T {
        self.types
            .extend_changed(self.receipt.types.iter().cloned());
        self.constants
            .extend_changed(self.receipt.constants.iter().cloned());
        for (id, key, origin) in &self.receipt.nominal_aggregates {
            self.nominal.insert(*id, (key.clone(), *origin));
            if self.source.aggregates().get(*id).is_none()
                && let Some(record) = self.current.stores.aggregates.get(*id)
            {
                self.nominal_shells.insert_missing(*id, record);
            }
        }
        self.types.extend_changed(self.helpers.types);
        self.constants.extend_changed(self.helpers.constants);
        for (id, input) in self.helpers.nominal {
            self.nominal.insert(id, input.identity());
            if let Some(definition) = input.source_definition() {
                self.nominal_shells.insert_missing(id, definition);
            }
        }
        *self.facets = self.prepared_facets;
        for key in &self.superseded_source_reads {
            self.pins.source.remove(key);
        }
        self.pins.extend(self.receipt.aggregates.iter().cloned());
        if let Some((id, definition)) = self.content_pin {
            self.pins.insert(id, definition);
        }
        if let Some((observer, proof)) = &self.observation {
            observer.record(|observed| {
                observed.types.extend(proof.types.iter().cloned());
                observed.constants.extend(proof.constants.iter().cloned());
                observed.aggregates.extend(proof.aggregates.iter().cloned());
                for key in &self.superseded_source_reads {
                    observed.aggregates.source.remove(key);
                }
                observed.aggregates.source.extend(
                    proof
                        .source_members
                        .iter()
                        .map(|(key, read)| (*key, read.clone())),
                );
                observed.nominals.extend(
                    proof
                        .nominal_aggregates
                        .iter()
                        .map(|(id, key, source)| (*id, (key.clone(), *source))),
                );
            });
        }
        if !self.receipt.source_members.is_empty() {
            self.pins.source.extend_changed(self.receipt.source_members);
        }
        self.result
    }
}

impl SemanticConstruction<'_> {
    /// Fork reflection over the exact aggregate reads the caller has already
    /// admitted for this descriptor closure. A construction's shared facets
    /// can still expose a Shape to another reader after this caller selected
    /// its Content; the caller's independent pins carry that distinction.
    pub fn fork_for_reflection(
        &self,
        records: &SemanticRecords<'_>,
        aggregates: &BTreeSet<AggregateId>,
    ) -> Result<SemanticConstruction<'static>, SemanticInputError> {
        self.source_admission_backing(records)?;
        let mut construction = self.fork_for_image()?;
        let selected = try_borrow_records(&records.aggregates)?;
        let mut pins: AggregateReadPins = aggregates
            .iter()
            .filter_map(|id| selected.get(id).map(|record| (*id, Arc::clone(record))))
            .collect();
        pins.source.extend(
            selected
                .source
                .iter()
                .filter(|(_, read)| aggregates.contains(&read.aggregate_id()))
                .map(|(key, read)| (*key, read.clone())),
        );
        construction.aggregates = Arc::new(Mutex::new(pins));
        Ok(construction)
    }

    pub fn prepare_source_namespace<'a>(
        &'a self,
        records: &'a SemanticRecords<'_>,
        pending: &PendingSourceNamespaceRead,
        publication: &PublishedSourceNamespace,
    ) -> Result<PreparedSourceReadAdmission<'a, SourceMemberNamespaceRead>, SemanticInputError>
    {
        let backing = self.source_admission_backing(records)?;
        let source = backing.source;
        if pending.owner != self.owner || publication.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !publication.is_committed() {
            return Err(SemanticInputError::ChangedAggregate(pending.aggregate));
        }
        if !Arc::ptr_eq(source, &pending.source) {
            return Err(SemanticInputError::DifferentImage);
        }
        if publication.aggregate_id() != pending.aggregate
            || publication.source() != pending.source()
            || publication.definition().source_body_fingerprint
                != pending.definition.source_body_fingerprint
            || pending.definition.key != publication.definition().key
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(
                pending.aggregate,
            ));
        }
        let result = SourceMemberNamespaceRead {
            namespace: publication.clone(),
            source: Arc::clone(source),
        };
        self.prepare_source_read(
            records,
            crate::aggregates::AggregateFinalizationInputs::default(),
            None,
            IssuedSourceRead::Namespace(result.clone()),
            result,
        )
    }

    pub fn prepare_source_member<'a>(
        &'a self,
        records: &'a SemanticRecords<'_>,
        pending: &PendingSourceMemberRead,
        publication: &PublishedSourceMember,
    ) -> Result<PreparedSourceReadAdmission<'a, ResolvedSourceMember>, SemanticInputError> {
        let backing = self.source_admission_backing(records)?;
        let source = backing.source;
        if publication.namespace.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !publication.is_committed() {
            return Err(SemanticInputError::ChangedAggregate(pending.aggregate_id()));
        }
        if !Arc::ptr_eq(source, &pending.namespace.source) {
            return Err(SemanticInputError::DifferentImage);
        }
        if publication.member != pending.member
            || !publication
                .namespace
                .same_publication(&pending.namespace.namespace)
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(
                pending.aggregate_id(),
            ));
        }
        let result = ResolvedSourceMember {
            namespace: pending.namespace.clone(),
            member: pending.member,
            ty: publication.ty,
            origin: SourceMemberOrigin::Completion(publication.clone()),
        };
        self.prepare_source_read(
            records,
            publication.inputs.as_ref().clone(),
            None,
            IssuedSourceRead::Member(Box::new(result.clone())),
            result,
        )
    }

    pub fn prepare_source_content<'a>(
        &'a self,
        records: &'a SemanticRecords<'_>,
        pending: &PendingSourceContentRead,
        publication: &PublishedSourceMembers,
    ) -> Result<PreparedSourceReadAdmission<'a, Arc<AggregateDef>>, SemanticInputError> {
        self.prepare_selected_source_content(records, pending, publication, None)
    }

    /// Admit the exact writer and the definition inputs by which this caller
    /// selected it in one reader scope. Neither is installed on refusal.
    pub fn prepare_selected_source_content<'a>(
        &'a self,
        records: &'a SemanticRecords<'_>,
        pending: &PendingSourceContentRead,
        publication: &PublishedSourceMembers,
        caller: Option<&SemanticInputReceipt>,
    ) -> Result<PreparedSourceReadAdmission<'a, Arc<AggregateDef>>, SemanticInputError> {
        let backing = self.source_admission_backing(records)?;
        let source = backing.source;
        if !publication.is_committed() {
            return Err(SemanticInputError::ChangedAggregate(
                publication.aggregate_id(),
            ));
        }
        if publication.namespace().owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        match &pending.source {
            PendingSourceContentSource::Namespace(namespace) => {
                if !Arc::ptr_eq(source, &namespace.source) {
                    return Err(SemanticInputError::DifferentImage);
                }
            },
            PendingSourceContentSource::Original(pending) => {
                if pending.owner != self.owner {
                    return Err(SemanticInputError::DifferentOwner);
                }
                if !Arc::ptr_eq(source, &pending.source) {
                    return Err(SemanticInputError::DifferentImage);
                }
            },
        }
        if !pending.selects_publication(publication) {
            return Err(SemanticInputError::ChangedAggregateIdentity(
                pending.aggregate_id(),
            ));
        }
        self.prepare_source_read(
            records,
            (*publication.0.inputs).clone(),
            caller,
            IssuedSourceRead::Content(SourceContentReadReceipt {
                publication: publication.clone(),
            }),
            Arc::clone(publication.definition()),
        )
    }

    pub(super) fn source_admission_backing<'a>(
        &'a self,
        records: &SemanticRecords<'_>,
    ) -> Result<SourceAdmissionBacking<'a>, SemanticInputError> {
        let SemanticConstructionBacking::Image {
            source,
            helper_types,
            helper_constants,
            member_facets,
            nominal_shells,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let SemanticRecordsBacking::ConstructionImage {
            source: selected_source,
            helper_types: selected_types,
            helper_constants: selected_constants,
            member_facets: selected_facets,
            nominal_shells: selected_shells,
            ..
        } = &records.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if self.owner != records.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !Arc::ptr_eq(source, selected_source)
            || !Arc::ptr_eq(helper_types, selected_types)
            || !Arc::ptr_eq(helper_constants, selected_constants)
            || !Arc::ptr_eq(member_facets, selected_facets)
            || !Arc::ptr_eq(nominal_shells, selected_shells)
        {
            return Err(SemanticInputError::DifferentImage);
        }
        Ok(SourceAdmissionBacking {
            source,
            member_facets,
            helper_types,
            helper_constants,
            nominal: &self.nominal_aggregates,
            nominal_shells,
        })
    }

    fn prepare_source_read<'a, T>(
        &'a self,
        records: &'a SemanticRecords<'_>,
        helpers: crate::aggregates::AggregateFinalizationInputs,
        caller: Option<&SemanticInputReceipt>,
        issued: IssuedSourceRead,
        result: T,
    ) -> Result<PreparedSourceReadAdmission<'a, T>, SemanticInputError> {
        let SourceAdmissionBacking {
            source,
            member_facets,
            helper_types,
            helper_constants,
            nominal,
            nominal_shells,
        } = self.source_admission_backing(records)?;
        let mut receipt = records.input_receipt();
        let SemanticConstructionBacking::Image { owner, .. } = &self.backing else {
            unreachable!("source admission backing is an image");
        };
        let current = owner
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let facets = try_borrow_records(member_facets)?;
        let types = try_borrow_records(helper_types)?;
        let constants = try_borrow_records(helper_constants)?;
        let nominal = try_borrow_records(nominal)?;
        let nominal_shells = try_borrow_records(nominal_shells)?;
        let pins = try_borrow_records(&records.aggregates)?;
        let (key, read) = issued.admit_pin(&pins)?;
        require_frozen_content(&pins, source, std::iter::once(&read), |_| false)?;
        let mut prepared_facets = facets.clone();
        let mut dependencies = SemanticInputReceipt {
            owner: self.owner,
            image_revision: Some(source.revision()),
            types: Vec::new(),
            constants: Vec::new(),
            aggregates: Vec::new(),
            nominal_aggregates: Vec::new(),
            source_members: SourceReads::default(),
        };
        let mut admitted = jai_base::HashSet::default();
        prepared_facets.admit_selected_read(
            &read,
            &current,
            source,
            &mut dependencies,
            &mut admitted,
        )?;
        dependencies.project_nested_predecessors(&pins, None, source, &prepared_facets)?;
        if let Some(caller) = caller {
            // These are direct selections, not predecessors inherited from
            // the writer. In particular a namesake Content is not its writer.
            if caller.owner != self.owner {
                return Err(SemanticInputError::DifferentOwner);
            }
            let mut caller = std::borrow::Cow::Borrowed(caller);
            let id = read.aggregate_id();
            let shape_key = SourceReadKey::SelectedShape(id);
            if let Some(issued @ SourceRead::SelectedShape(shape)) =
                caller.source_members.get(&shape_key)
                && let Some(writer) = read.content_publication()
            {
                if !writer.closes_shape(shape)
                    || prepared_facets
                        .selected_shape(id)
                        .is_some_and(|other| !other.same_issuance(shape))
                    || matches!(pins.source.get(&shape_key), Some(SourceRead::SelectedShape(other)) if !other.same_issuance(shape))
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                issued.authenticate_live(&current, source.owner_id())?;
                caller.to_mut().source_members.remove(&shape_key);
            }
            require_frozen_content(&pins, source, caller.source_members.values(), |_| false)?;
            prepared_facets.admit_member_inputs(
                [caller.as_ref()],
                MemberInputScope::Ordinary,
                &current,
                source,
                &mut dependencies,
                &mut admitted,
            )?;
        }
        // The content writer may have selected a completed composition over
        // its lexical backing. Transfer that exact pair, never a second
        // physical record or a replacement for an independent reader pin.
        let mut composed_dependencies = BTreeSet::new();
        for (id, expected) in &dependencies.aggregates {
            if let Some(proof) = prepared_facets.completed_composition(*id)
                && Arc::ptr_eq(proof.definition(), expected)
                && matches!(dependencies.source_members.get(&SourceReadKey::SelectedShape(*id)),
                    Some(SourceRead::SelectedShape(shape)) if proof.completes(shape))
            {
                let original = source.aggregates().get(*id);
                if current
                    .stores
                    .aggregates
                    .installed_composition(*id)
                    .is_none_or(|live| {
                        !Arc::ptr_eq(live.definition(), expected) || !live.completes(proof.shape())
                    })
                    || pins.conflicts_with_completed_record(expected)
                    || original.is_some_and(|record| {
                        record.source_complete
                            && !Arc::ptr_eq(record, expected)
                            && !proof.retains_lexical_record(record)
                            && !source.aggregates().issued_source_content(*id).is_some_and(
                                |content| {
                                    Arc::ptr_eq(content.definition(), record)
                                        && proof.retains_lexical_content(content)
                                },
                            )
                    })
                {
                    return Err(SemanticInputError::ChangedAggregate(*id));
                }
                composed_dependencies.insert(*id);
            }
        }
        require_frozen_content(
            &pins,
            source,
            dependencies.source_members.values().filter(|read| {
                !matches!(read, SourceRead::SelectedShape(shape)
                    if composed_dependencies.contains(&shape.definition().id))
            }),
            |namespace| {
                matches!(&read, SourceRead::SelectedShape(shape)
                if shape.definition().id == namespace.definition().id && shape.uses_namespace(namespace))
            },
        )?;
        dependencies
            .source_members
            .refresh_for_image(source, &prepared_facets)?;
        receipt.merge_selected(&dependencies)?;
        super::value_inputs::validate_value_records(
            source,
            &current.stores,
            &types,
            &constants,
            receipt.types.iter().map(|(id, record)| (*id, record)),
            receipt.constants.iter().map(|(id, record)| (*id, record)),
        )?;
        for (id, expected) in &dependencies.aggregates {
            let captured = pins.get(id).or_else(|| source.aggregates().get(*id));
            let admitted =
                prepared_facets.admitted_dependency_record(*id, &dependencies.source_members);
            if !composed_dependencies.contains(id)
                && captured.is_some_and(|old| old.source_complete && !Arc::ptr_eq(old, expected))
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
            let provisional = matches!(
                dependencies.source_members.get(&SourceReadKey::ProvisionalContent(*id)),
                Some(SourceRead::ProvisionalContent(content))
                    if Arc::ptr_eq(content.definition(), expected)
            );
            if !provisional
                && admitted
                    .or(captured)
                    .is_some_and(|old| !Arc::ptr_eq(old, expected))
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
            if !provisional
                && admitted.is_none()
                && captured.is_none()
                && current
                    .stores
                    .aggregates
                    .get(*id)
                    .is_none_or(|old| !Arc::ptr_eq(old, expected))
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        for (id, key, origin) in &dependencies.nominal_aggregates {
            let captured = source.aggregates().get(*id);
            let shell = nominal_shells.get(id);
            let current_record = current.stores.aggregates.get(*id);
            let matches_identity =
                |record: &Arc<AggregateDef>| record.key == *key && record.source == *origin;
            if captured.is_some_and(|record| !matches_identity(record))
                || shell.is_some_and(|record| !matches_identity(record))
                || (captured.is_none()
                    && current_record.is_none_or(|record| !matches_identity(record)))
                || nominal
                    .get(id)
                    .is_some_and(|old| old != &(key.clone(), *origin))
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        let superseded_source_reads = pins
            .source
            .iter()
            .filter_map(|(previous_key, previous)| {
                let SourceReadKey::ImageAggregate(id) = previous_key else {
                    return None;
                };
                let SourceRead::ImageAggregate(image) = previous else {
                    return None;
                };
                (Arc::ptr_eq(source, &image.source)
                    && read.supersedes_aggregate(*id, &image.definition))
                .then_some(*previous_key)
            })
            .collect::<Vec<_>>();
        for key in &superseded_source_reads {
            receipt.source_members.remove(key);
        }
        for (id, record) in &helpers.types {
            if source
                .types()
                .get_shared(*id)
                .or_else(|| types.get(id).cloned())
                .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
            {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, record) in &helpers.constants {
            if source
                .constants()
                .get_shared(*id)
                .or_else(|| constants.get(id).cloned())
                .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
            {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        for (id, identity) in &helpers.nominal {
            if nominal
                .get(id)
                .is_some_and(|previous| *previous != identity.identity())
                || source
                    .aggregates()
                    .get(*id)
                    .is_some_and(|definition| !identity.matches_record(definition))
                || nominal_shells
                    .get(id)
                    .is_some_and(|definition| !identity.matches_record(definition))
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        for (id, definition) in &helpers.aggregates {
            let selected_provisional = read.content_publication().and_then(|publication| {
                let receipt = publication.selected_inputs();
                receipt
                    .source_members
                    .get(&SourceReadKey::ProvisionalContent(*id))
            });
            let retained_provisional = pins.source.get(&SourceReadKey::ProvisionalContent(*id));
            if selected_provisional
                .zip(retained_provisional)
                .is_some_and(|(selected, retained)| !selected.same_facet(retained))
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
            let provisional = match selected_provisional.or(retained_provisional) {
                Some(SourceRead::ProvisionalContent(content)) => Some(content),
                _ => None,
            };
            if let Some(provisional) = provisional
                && (!Arc::ptr_eq(provisional.definition(), definition)
                    || provisional.namespace.source.owner_id() != source.owner_id()
                    || provisional.namespace.source.universe_id() != source.universe_id()
                    || source
                        .aggregates()
                        .get(*id)
                        .is_none_or(|source_definition| {
                            !same_source_identity(
                                source_definition,
                                provisional.namespace.definition(),
                            )
                        })
                    || !same_source_identity(
                        provisional.namespace.definition(),
                        provisional.definition(),
                    ))
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
            let image = pins.image_aggregate(*id, source);
            let selected_aggregate = if composed_dependencies.contains(id) {
                prepared_facets
                    .completed_composition(*id)
                    .map(|proof| proof.definition())
            } else {
                selected_image_aggregate_record(
                    *id,
                    pins.get(id),
                    provisional.map(ProvisionalSourceContent::definition),
                    image,
                    &prepared_facets,
                    source.aggregates(),
                )
            };
            if let Some(current) = selected_aggregate
                && !Arc::ptr_eq(current, definition)
                && !read.supersedes_aggregate(*id, current)
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
            let (key, facet) = if helpers.provisional_aggregates.contains(id) {
                (
                    MemberFacetKey::ProvisionalAggregate(*id),
                    MemberFacet::ProvisionalAggregate(Arc::clone(definition)),
                )
            } else {
                (
                    MemberFacetKey::SupportingAggregate(*id),
                    MemberFacet::SupportingAggregate(Arc::clone(definition)),
                )
            };
            if let Some(existing) = prepared_facets.facet(&key) {
                let previous = match existing {
                    MemberFacet::ProvisionalAggregate(previous)
                    | MemberFacet::SupportingAggregate(previous) => previous,
                    _ => unreachable!("aggregate helper facet key"),
                };
                if !Arc::ptr_eq(previous, definition) {
                    return Err(SemanticInputError::ChangedAggregate(*id));
                }
            } else {
                prepared_facets.insert_if_absent(key, facet);
            }
        }
        if let Some(previous) = pins.source.get(&key)
            && !previous.same_facet(&read)
        {
            return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
        }
        let observation = records.observation.clone().map(|observer| {
            dependencies.source_members.insert(key, read.clone());
            (observer, dependencies)
        });
        let content_pin = if let SourceRead::Content(content) = &read {
            let id = content.aggregate_id();
            let definition = content.definition();
            if pins.get(&id).is_some_and(|previous| {
                !Arc::ptr_eq(previous, definition) && !read.supersedes_aggregate(id, previous)
            }) {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
            receipt.aggregates.retain(|(previous_id, previous)| {
                Arc::ptr_eq(previous, definition)
                    || !read.supersedes_aggregate(*previous_id, previous)
            });
            if let Ok(index) = receipt.aggregates.binary_search_by_key(&id, |(id, _)| *id)
                && !Arc::ptr_eq(&receipt.aggregates[index].1, definition)
            {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
            Some((id, Arc::clone(definition)))
        } else {
            None
        };
        receipt.source_members.insert(key, read);
        Ok(PreparedSourceReadAdmission {
            observation,
            source: Arc::clone(source),
            current,
            facets,
            prepared_facets,
            types,
            constants,
            nominal,
            nominal_shells,
            pins,
            content_pin,
            superseded_source_reads,
            helpers,
            receipt,
            result,
        })
    }
}

impl SemanticRecords<'_> {
    /// Recover the candidate from the actual record chosen by the member
    /// lookup. An explicit offer, completed composition, or a Shape is not
    /// authority to request an ordinary lexical field Header.
    pub(crate) fn selected_source_field_namespace(
        &self,
        selected: &Arc<AggregateDef>,
    ) -> Result<Option<super::SelectedMemberNamespace>, SemanticInputError> {
        let id = selected.id;
        let SemanticRecordsBacking::ConstructionImage { member_facets, .. } = &self.backing else {
            return Ok(None);
        };
        if self.explicit_member_access(id).is_some() {
            return Ok(None);
        }
        let facets = try_borrow_records(member_facets)?;
        if facets.completed_composition(id).is_some()
            || facets.selected_shape(id).is_some()
            || !facets
                .selected_namespace_view(id)
                .is_some_and(|view| Arc::ptr_eq(view, selected))
        {
            return Ok(None);
        }
        Ok(facets
            .selected_namespace(id)
            .filter(|namespace| namespace.selects_ordinary_source_fields())
            .cloned())
    }

    /// Resume within the same candidate, even if a separate operation has
    /// since admitted its checked Shape. The completed field must be an
    /// admitted result of this candidate, not merely a field of the same name.
    pub(crate) fn refined_source_field_view(
        &self,
        selected: &super::SelectedMemberNamespace,
        member: AggregateMemberId,
    ) -> Result<Arc<AggregateDef>, SemanticInputError> {
        let id = selected.definition().id;
        let SemanticRecordsBacking::ConstructionImage { member_facets, .. } = &self.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if self.explicit_member_access(id).is_some() {
            return Err(SemanticInputError::UnselectedMemberAccess(id));
        }
        let facets = try_borrow_records(member_facets)?;
        if facets.completed_composition(id).is_some()
            || !facets
                .selected_namespace(id)
                .is_some_and(|view| view.same_read(selected))
            || !facets
                .selected_member_type(id, member)
                .is_some_and(|result| {
                    result.namespace().same_read(selected) && result.ty().is_some()
                })
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        Ok(Arc::clone(
            facets
                .selected_namespace_view(id)
                .expect("selected namespace"),
        ))
    }

    /// Namespace reads retain names and completed member inputs, not an
    /// aggregate-content pin that would prevent another pending type completing.
    pub(super) fn record_selected_namespace_view(
        &self,
        namespace: super::SelectedMemberNamespace,
        definition: Arc<AggregateDef>,
        types: Vec<super::SelectedMemberType>,
    ) -> Result<Arc<AggregateDef>, SemanticInputError> {
        let id = namespace.definition().id;
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        if pins.get(&id).is_some() {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let reads = std::iter::once((
            SourceReadKey::SelectedNamespace(id),
            SourceRead::SelectedNamespace(namespace),
        ))
        .chain(types.into_iter().map(|member| {
            (
                SourceReadKey::SelectedMemberType(id, Some(member.member())),
                SourceRead::SelectedMemberType(member),
            )
        }))
        .collect::<Vec<_>>();
        for (key, read) in &reads {
            if pins
                .source
                .get(key)
                .is_some_and(|previous| !previous.same_facet(read))
            {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
        }
        for (key, read) in reads {
            self.observe_source_read(key, &read);
            pins.source.insert(key, read);
        }
        Ok(definition)
    }

    /// Source declarations admitted after the immutable image was captured live
    /// in its nominal shells. Neither route discovers later live-owner records.
    fn retained_source_definition(
        &self,
        aggregate: AggregateId,
    ) -> Result<Option<Arc<AggregateDef>>, SemanticInputError> {
        let SemanticRecordsBacking::ConstructionImage {
            source,
            nominal_shells,
            ..
        } = &self.backing
        else {
            return Ok(None);
        };

        if let Some(definition) = source.aggregates().get(aggregate) {
            return Ok(Some(Arc::clone(definition)));
        }
        Ok(try_borrow_records(nominal_shells)?.get(&aggregate).cloned())
    }

    /// Retain this reader's original Content request independently of its
    /// selected candidate Namespace or Shape. Concrete nominal shells retain
    /// their actual root; an unapplied constructor has no concrete Content.
    pub fn source_content_pending_read(
        &self,
        aggregate: AggregateId,
    ) -> Result<Option<PendingSourceContentRead>, SemanticInputError> {
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Ok(None);
        };
        let admitted = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .source
            .get(&SourceReadKey::Content(aggregate))
            .cloned();
        if let Some(read) = admitted {
            let SourceRead::Content(content) = read else {
                return Err(SemanticInputError::ChangedAggregate(aggregate));
            };
            let facets = try_borrow_records(member_facets)?;
            if !content.authenticates_image(source, &facets) {
                return Err(SemanticInputError::ChangedAggregate(aggregate));
            }
            let pending_source = if matches!(
                content.publication.0.root.key.kind,
                crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
            ) {
                PendingSourceContentSource::Original(PendingSourceNamespaceRead {
                    owner: self.owner,
                    source: Arc::clone(source),
                    aggregate,
                    definition: Arc::clone(&content.publication.0.root),
                })
            } else {
                PendingSourceContentSource::Namespace(SourceMemberNamespaceRead {
                    namespace: content.publication.namespace().clone(),
                    source: Arc::clone(source),
                })
            };
            return Ok(Some(PendingSourceContentRead {
                source: pending_source,
            }));
        }
        let namespace = {
            let facets = try_borrow_records(member_facets)?;
            facets.namespace(aggregate).cloned()
        };
        if let Some(namespace) = namespace {
            return Ok(Some(PendingSourceContentRead::new(
                SourceMemberNamespaceRead {
                    namespace,
                    source: Arc::clone(source),
                },
            )));
        }
        let Some(definition) = self
            .retained_source_definition(aggregate)?
            .filter(|definition| {
                definition.source.is_some()
                    && !definition.is_unapplied_constructor()
                    && (definition.parameters.is_empty() || definition.instance_state().is_some())
            })
        else {
            return Ok(None);
        };
        Ok(Some(PendingSourceContentRead {
            source: PendingSourceContentSource::Original(PendingSourceNamespaceRead {
                owner: self.owner,
                source: Arc::clone(source),
                aggregate,
                definition,
            }),
        }))
    }

    pub fn source_content_read(
        &self,
        aggregate: AggregateId,
    ) -> Result<Option<SourceContentRead>, SemanticInputError> {
        self.read_source_content(aggregate, false, None)
    }

    /// Read a source body's completed Content, or select its exact pending
    /// producer. An admitted type-ready Shape is not a body publication.
    pub fn closed_source_content_read(
        &self,
        aggregate: AggregateId,
    ) -> Result<Option<SourceContentRead>, SemanticInputError> {
        self.read_source_content(aggregate, true, None)
    }

    fn read_source_content(
        &self,
        aggregate: AggregateId,
        require_closed: bool,
        structural: Option<&mut StructuralSourceMembers>,
    ) -> Result<Option<SourceContentRead>, SemanticInputError> {
        if self
            .explicit_member_access(aggregate)
            .is_some_and(|access| !access.has_shape())
        {
            // A missing access decision is not a pending lexical publication.
            return Err(SemanticInputError::UnselectedMemberAccess(aggregate));
        }
        if let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        {
            let (publication, supporting, namespace) = {
                let facets = try_borrow_records(member_facets)?;
                (
                    facets.source_content(aggregate).cloned(),
                    facets.supporting_aggregate(aggregate).cloned(),
                    facets.namespace(aggregate).cloned(),
                )
            };
            if let Some(publication) = publication {
                let read_source = if let Some(namespace) = namespace {
                    PendingSourceContentSource::Namespace(SourceMemberNamespaceRead {
                        namespace,
                        source: Arc::clone(source),
                    })
                } else {
                    PendingSourceContentSource::Original(PendingSourceNamespaceRead {
                        owner: self.owner,
                        source: Arc::clone(source),
                        aggregate,
                        definition: Arc::clone(&publication.0.root),
                    })
                };
                self.record_source_content(read_source, publication.clone())?;
                if let Some(structural) = structural {
                    structural.retain(&publication);
                }
                return Ok(Some(SourceContentRead::Ready(Arc::clone(
                    publication.definition(),
                ))));
            }
            let pending_types = {
                let facets = try_borrow_records(member_facets)?;
                facets.selected_namespace(aggregate).is_some()
                    && facets.selected_shape(aggregate).is_none()
            };
            let selected = try_borrow_records(member_facets)?
                .selected_shape(aggregate)
                .cloned();
            if require_closed && (pending_types || selected.is_some()) {
                return Ok(self
                    .source_content_pending_read(aggregate)?
                    .map(SourceContentRead::Pending));
            }
            if pending_types {
                return Ok(None);
            }
            if let Some(selected) = selected {
                // Selection records this exact candidate; source publication
                // readiness is independent of the candidate's type-ready shape.
                return self
                    .aggregate_record(aggregate)
                    .map(|record| Some(SourceContentRead::Ready(record)))
                    .ok_or(SemanticInputError::MissingAggregate(
                        selected.definition().id,
                    ));
            }
            if supporting
                .as_ref()
                .is_some_and(|record| !require_closed || record.source_complete)
            {
                return self
                    .aggregate_record(aggregate)
                    .map(|definition| Some(SourceContentRead::Ready(definition)))
                    .ok_or(SemanticInputError::MissingAggregate(aggregate));
            }
        }
        if let SemanticRecordsBacking::ConstructionImage { source, .. } = &self.backing
            && let Some(definition) =
                self.retained_source_definition(aggregate)?
                    .filter(|definition| {
                        definition.instance_state().is_none()
                            && definition.source.is_some()
                            && definition.parameters.is_empty()
                            && matches!(
                                definition.key.kind,
                                crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
                            )
                    })
        {
            return Ok(Some(SourceContentRead::Pending(PendingSourceContentRead {
                source: PendingSourceContentSource::Original(PendingSourceNamespaceRead {
                    owner: self.owner,
                    source: Arc::clone(source),
                    aggregate,
                    definition,
                }),
            })));
        }
        let Some(namespace) = self.source_namespace_read(aggregate)? else {
            return Ok(None);
        };
        let namespace = match namespace {
            SourceNamespaceRead::Pending(pending) => {
                return Ok(Some(SourceContentRead::NamespacePending(pending)));
            },
            SourceNamespaceRead::Ready(namespace) => namespace,
        };
        let SemanticRecordsBacking::ConstructionImage { member_facets, .. } = &self.backing else {
            unreachable!("source namespace belongs to an image construction");
        };
        let publication = member_facets
            .lock()
            .expect("construction member facets were poisoned")
            .source_content(aggregate)
            .cloned();
        if let Some(publication) = publication {
            if !publication
                .namespace()
                .same_publication(&namespace.namespace)
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(aggregate));
            }
            self.record_source_content(
                PendingSourceContentSource::Namespace(namespace),
                publication.clone(),
            )?;
            if let Some(structural) = structural {
                structural.retain(&publication);
            }
            return Ok(Some(SourceContentRead::Ready(Arc::clone(
                publication.definition(),
            ))));
        }
        Ok(Some(SourceContentRead::Pending(
            PendingSourceContentRead::new(namespace),
        )))
    }

    pub fn source_namespace_read(
        &self,
        aggregate: AggregateId,
    ) -> Result<Option<SourceNamespaceRead>, SemanticInputError> {
        if self.explicit_member_access(aggregate).is_some() {
            // Do not offer the lexical namespace in place of the operation's
            // explicit member selection. Its caller owns the actual offer.
            return Ok(None);
        }
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Ok(None);
        };
        let definition = self.retained_source_definition(aggregate)?;
        let Some(definition) = definition.filter(|definition| {
            (definition.instance_state().is_none() || definition.is_unapplied_constructor())
                && definition.source.is_some()
                && matches!(
                    definition.key.kind,
                    crate::AggregateKind::Struct | crate::AggregateKind::Union
                )
        }) else {
            return Ok(None);
        };
        let namespace = {
            let facets = try_borrow_records(member_facets)?;
            // The pinned completion already supplies the member identities for
            // this reader. A separate lexical namespace cannot supersede it.
            if let Some(completed) = facets.completed_composition(aggregate)
                && try_borrow_records(&self.aggregates)?
                    .get(&aggregate)
                    .is_some_and(|record| Arc::ptr_eq(record, completed.definition()))
            {
                return Ok(None);
            }
            if facets.selected_namespace(aggregate).is_some()
                || facets.selected_shape(aggregate).is_some()
                || facets.source_content(aggregate).is_some()
                || facets.supporting_aggregate(aggregate).is_some()
            {
                return Ok(None);
            }
            facets.namespace(aggregate).cloned()
        };
        let Some(namespace) = namespace else {
            return Ok(Some(SourceNamespaceRead::Pending(
                PendingSourceNamespaceRead {
                    owner: self.owner,
                    source: Arc::clone(source),
                    aggregate,
                    definition: Arc::clone(&definition),
                },
            )));
        };
        if namespace.owner != self.owner
            || namespace.source() != definition.source.expect("source aggregate")
            || namespace.definition().source_body_fingerprint != definition.source_body_fingerprint
            || namespace.definition().key != definition.key
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(aggregate));
        }
        let read = SourceMemberNamespaceRead {
            namespace,
            source: Arc::clone(source),
        };
        self.record_source_read(
            SourceReadKey::Namespace(aggregate),
            SourceRead::Namespace(read.clone()),
        )?;
        Ok(Some(SourceNamespaceRead::Ready(read)))
    }

    pub fn source_member_type(
        &self,
        namespace: &SourceMemberNamespaceRead,
        member: AggregateMemberId,
    ) -> Result<SourceMemberTypeRead, SemanticInputError> {
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let aggregate = namespace.aggregate_id();
        if !Arc::ptr_eq(source, &namespace.source) || namespace.namespace.owner != self.owner {
            return Err(SemanticInputError::DifferentImage);
        }
        let key = SourceReadKey::Member(aggregate, member);
        {
            let pins = self
                .aggregates
                .lock()
                .expect("semantic record pins were poisoned");
            if let Some(SourceRead::Member(selected)) = pins.source.get(&key) {
                if !selected
                    .namespace
                    .namespace
                    .same_publication(&namespace.namespace)
                {
                    return Err(SemanticInputError::ChangedAggregateIdentity(aggregate));
                }
                return Ok(SourceMemberTypeRead::Ready(selected.clone()));
            }
        }
        let field_type = field_type_for_identity(namespace.definition(), member)?;
        let publication = {
            let facets = member_facets
                .lock()
                .expect("construction member facets were poisoned");
            if !facets
                .namespace(aggregate)
                .is_some_and(|selected| selected.same_publication(&namespace.namespace))
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(aggregate));
            }
            facets.completed_member(aggregate, member)?
        };
        let (ty, origin) = if let Some(publication) = publication {
            if !publication
                .namespace()
                .same_publication(&namespace.namespace)
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(aggregate));
            }
            (
                publication.ty(),
                SourceMemberOrigin::Completion(publication),
            )
        } else if let crate::FieldTypeSpec::Known(ty) = field_type
            && source_member_type_is_ready(
                &|ty| self.type_record(ty),
                &|id| self.aggregate_has_resolved_type_identity(id),
                ty,
            )
        {
            (ty, SourceMemberOrigin::Namespace)
        } else {
            return Ok(SourceMemberTypeRead::Pending(PendingSourceMemberRead {
                namespace: namespace.clone(),
                member,
            }));
        };
        self.type_record(ty)
            .ok_or(SemanticInputError::MissingType(ty))?;
        let selected = ResolvedSourceMember {
            namespace: namespace.clone(),
            member,
            ty,
            origin,
        };
        self.record_source_read(key, SourceRead::Member(selected.clone()))?;
        Ok(SourceMemberTypeRead::Ready(selected))
    }

    /// Project fields from the Content already selected by this reader, but
    /// only if that publication closed the exact requested Shape. This does
    /// not install a predecessor or select another publication.
    pub fn selected_content_for_member_shape(
        &self,
        shape: &super::SelectedMemberShape,
    ) -> Result<Option<Arc<AggregateDef>>, SemanticInputError> {
        if shape.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if self
            .explicit_member_access(shape.definition().id)
            .is_some_and(|access| !access.allows_shape(shape))
        {
            return Ok(None);
        }
        let pins = try_borrow_records(&self.aggregates)?;
        let record = pins.content_for_shape(shape)?.cloned();
        if record.is_some() {
            let key = SourceReadKey::Content(shape.definition().id);
            if let Some(read) = pins.source.get(&key) {
                self.observe_source_read(key, read);
            }
        }
        Ok(record)
    }

    /// Reuse a whole Content read behind its own lexical Namespace, not an
    /// arbitrary committed record from another reader or composition.
    pub(super) fn selected_content_for_namespace(
        &self,
        namespace: &super::SelectedMemberNamespace,
    ) -> Option<Arc<AggregateDef>> {
        let id = namespace.definition().id;
        let pins = try_borrow_records(&self.aggregates).ok()?;
        let key = SourceReadKey::Content(id);
        let read = pins.source.get(&key)?;
        let SourceRead::Content(content) = read else {
            return None;
        };
        let definition = content.definition();
        if !content
            .publication
            .backs_selected_namespace(definition, namespace)
            || pins
                .get(&id)
                .is_some_and(|pin| !Arc::ptr_eq(pin, definition))
        {
            return None;
        }
        self.observe_source_read(key, read);
        Some(Arc::clone(definition))
    }

    /// Read an already selected physical composition without reselecting its
    /// lexical Content. Both remain part of the original reader's provenance.
    pub fn captured_composed_placement(
        &self,
        aggregate: AggregateId,
        ty: TypeId,
    ) -> Result<Option<Arc<AggregateDef>>, SemanticInputError> {
        if self.explicit_member_access(aggregate).is_some() {
            // This path is for a captured whole frame, not a Header offer.
            return Ok(None);
        }
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Ok(None);
        };
        let facets = try_borrow_records(member_facets)?;
        let Some(completed) = facets.completed_composition(aggregate) else {
            return Ok(None);
        };
        let definition = completed.definition();
        let pins = try_borrow_records(&self.aggregates)?;
        let key = SourceReadKey::Content(aggregate);
        let Some(predecessor @ SourceRead::Content(content)) = pins.source.get(&key) else {
            return Ok(None);
        };
        if completed.shape().aggregate_type() != ty
            || !pins
                .get(&aggregate)
                .is_some_and(|pin| Arc::ptr_eq(pin, definition))
            || !source
                .aggregates()
                .get(aggregate)
                .is_some_and(|record| Arc::ptr_eq(record, definition))
            || !content.publication.is_committed()
            || !completed.retains_lexical_content(&content.publication)
            || pins
                .source
                .conflicts_with_completed_record_except_content(definition, Some(predecessor))
        {
            return Ok(None);
        }
        self.observe_aggregate(definition);
        Ok(Some(Arc::clone(definition)))
    }

    /// Retain the reader's already selected Content for a field Header that
    /// belongs to the exact final record or to the issued Shape it closed.
    /// The proof binds the field to this Shape: through the Shape's own
    /// namespace, or for a namespace-free source Shape through the authored
    /// Header (the caller checks its source correspondence). The member and
    /// type must agree with both records. No other layout or defaults are selected.
    pub fn selected_final_content_field(
        &self,
        shape: &super::SelectedMemberShape,
        field: super::ContentFieldProof<'_>,
    ) -> Result<Option<super::SemanticInputReceipt>, SemanticInputError> {
        if shape.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let (member, ty) = match field {
            super::ContentFieldProof::Selected(field) => {
                if !shape.uses_namespace(field.namespace()) {
                    return Err(SemanticInputError::DifferentOwner);
                }
                (field.member(), field.ty())
            },
            super::ContentFieldProof::AuthoredSource { member, ty } => {
                if !shape.is_source() || shape.selects_namespace() {
                    return Err(SemanticInputError::DifferentOwner);
                }
                (member, Some(ty))
            },
        };
        let known = |spec| matches!(spec, crate::FieldTypeSpec::Known(found) if Some(found) == ty);
        let id = shape.definition().id;
        let key = SourceReadKey::Content(id);
        if self
            .explicit_member_access(id)
            .is_some_and(|access| !access.allows_shape(shape))
        {
            return Err(SemanticInputError::UnselectedMemberAccess(id));
        }
        let pins = try_borrow_records(&self.aggregates)?;
        let Some(read @ SourceRead::Content(content)) = pins.source.get(&key) else {
            return Ok(None);
        };
        if !(content.publication.closes_shape(shape)
            || content
                .publication
                .retains_committed_record(shape.definition()))
            || pins
                .get(&id)
                .is_some_and(|pin| !Arc::ptr_eq(pin, content.definition()))
            || !known(field_type_for_identity(shape.definition(), member)?)
            || !known(field_type_for_identity(content.definition(), member)?)
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let read = read.clone();
        drop(pins);
        let mut receipt = self.selected_values([], [])?;
        receipt.source_members.insert(key, read);
        Ok(Some(receipt))
    }

    /// Pin the exact admitted candidate and retain its issuing proof in receipts.
    pub(super) fn record_selected_member_shape(
        &self,
        shape: super::SelectedMemberShape,
    ) -> Result<Arc<AggregateDef>, SemanticInputError> {
        if shape.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let id = shape.definition().id;
        let definition = Arc::clone(shape.definition());
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        let key = SourceReadKey::SelectedShape(id);
        let read = SourceRead::SelectedShape(shape);
        if pins
            .get(&id)
            .is_some_and(|previous| !Arc::ptr_eq(previous, &definition))
            || pins
                .source
                .get(&key)
                .is_some_and(|previous| !previous.same_facet(&read))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        self.observe_source_read(key, &read);
        pins.source.insert(key, read);
        pins.entry(id).or_insert_with(|| Arc::clone(&definition));
        Ok(definition)
    }

    pub(super) fn record_source_read(
        &self,
        key: SourceReadKey,
        read: SourceRead,
    ) -> Result<(), SemanticInputError> {
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        if let Some(previous) = pins.source.get(&key) {
            if previous.same_facet(&read) {
                self.observe_source_read(key, previous);
                return Ok(());
            }
            return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
        }
        self.observe_source_read(key, &read);
        pins.source.insert(key, read);
        Ok(())
    }

    fn observe_source_read(&self, key: SourceReadKey, read: &SourceRead) {
        if let Some(observer) = &self.observation {
            observer.record(|observed| {
                observed.aggregates.source.insert(key, read.clone());
            });
        }
    }

    pub fn record_provisional_source_content(
        &self,
        content: ProvisionalSourceContent,
    ) -> Result<(), SemanticInputError> {
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let id = content.aggregate_id();
        if !Arc::ptr_eq(source, &content.namespace.source)
            || content.namespace.namespace.owner != self.owner
            || content.definition.id != id
            || !content.definition.source_complete
            || content.definition.source.is_none()
            || content.definition.instance_state().is_some()
            || !content.definition.parameters.is_empty()
            || !matches!(
                content.definition.key.kind,
                crate::AggregateKind::Struct | crate::AggregateKind::Union
            )
            || !same_source_identity(content.namespace.definition(), content.definition.as_ref())
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(id));
        }
        preserve_ready_members(
            content.namespace.definition(),
            &content.definition,
            source.stores(),
            true,
        )
        .map_err(|error| match error {
            SourceMemberPublicationError::Input(error) => error,
            _ => SemanticInputError::ChangedAggregate(id),
        })?;
        let facets = try_borrow_records(member_facets)?;
        if !facets
            .namespace(id)
            .is_some_and(|namespace| namespace.same_publication(&content.namespace.namespace))
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(id));
        }
        drop(facets);
        if let Some(SourceRead::Content(previous)) = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .source
            .get(&SourceReadKey::Content(id))
            && !Arc::ptr_eq(&content.definition, previous.definition())
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let key = SourceReadKey::ProvisionalContent(id);
        let content_definition = Arc::clone(&content.definition);
        let read = SourceRead::ProvisionalContent(content);
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        if let Some(previous) = pins.source.get(&key) {
            if previous.same_facet(&read) {
                self.observe_source_read(key, previous);
                return Ok(());
            }
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        if let Some(SourceRead::ImageAggregate(previous)) =
            pins.source.get(&SourceReadKey::ImageAggregate(id))
            && !Arc::ptr_eq(&previous.source, source)
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        if pins
            .get(&id)
            .is_some_and(|previous| !same_source_identity(previous, &content_definition))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        self.observe_source_read(key, &read);
        pins.source.insert(key, read);
        Ok(())
    }

    #[expect(
        clippy::map_entry,
        reason = "entry requires mutable access and would copy an unchanged shared source-read map"
    )]
    fn record_source_content(
        &self,
        source: PendingSourceContentSource,
        publication: PublishedSourceMembers,
    ) -> Result<(), SemanticInputError> {
        let aggregate = publication.aggregate_id();
        let key = SourceReadKey::Content(aggregate);
        let source_matches = match &source {
            PendingSourceContentSource::Namespace(namespace) => {
                Arc::ptr_eq(
                    &namespace.source,
                    self.source_image()
                        .ok_or(SemanticInputError::NotImageConstruction)?,
                ) && namespace
                    .namespace
                    .same_publication(publication.namespace())
            },
            PendingSourceContentSource::Original(pending) => {
                pending.owner == self.owner
                    && self
                        .source_image()
                        .is_some_and(|source| Arc::ptr_eq(&pending.source, source))
                    && Arc::ptr_eq(&pending.definition, &publication.0.root)
            },
        };
        if !source_matches {
            return Err(SemanticInputError::DifferentImage);
        }
        let read = SourceRead::Content(SourceContentReadReceipt {
            publication: publication.clone(),
        });
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        if pins
            .source
            .get(&key)
            .is_some_and(|previous| !previous.same_facet(&read))
        {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        if pins.get(&aggregate).is_some_and(|previous| {
            !Arc::ptr_eq(previous, publication.definition())
                && !read.supersedes_aggregate(aggregate, previous)
        }) {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        pins.insert(aggregate, Arc::clone(publication.definition()));
        self.observe_source_read(key, &read);
        if !pins.source.contains_key(&key) {
            pins.source.insert(key, read);
        }
        Ok(())
    }

    pub(super) fn record_published_source_content(
        &self,
        publication: PublishedSourceMembers,
    ) -> Result<(), SemanticInputError> {
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let aggregate = publication.aggregate_id();
        let admitted = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .source
            .get(&SourceReadKey::Content(aggregate))
            .cloned();
        let source_read = match admitted {
            Some(SourceRead::Content(content))
                if content.publication.same_publication(&publication) =>
            {
                PendingSourceContentSource::Namespace(SourceMemberNamespaceRead {
                    namespace: content.publication.namespace().clone(),
                    source: Arc::clone(source),
                })
            },
            Some(_) => return Err(SemanticInputError::ChangedAggregate(aggregate)),
            None => {
                let namespace = {
                    let facets = try_borrow_records(member_facets)?;
                    facets.namespace(aggregate).cloned()
                };
                match namespace {
                    Some(namespace) => {
                        PendingSourceContentSource::Namespace(SourceMemberNamespaceRead {
                            namespace,
                            source: Arc::clone(source),
                        })
                    },
                    None => PendingSourceContentSource::Original(PendingSourceNamespaceRead {
                        owner: self.owner,
                        source: Arc::clone(source),
                        aggregate,
                        definition: Arc::clone(&publication.0.root),
                    }),
                }
            },
        };
        self.record_source_content(source_read, publication)
    }

    fn source_image(&self) -> Option<&Arc<SemanticStoresImage>> {
        let SemanticRecordsBacking::ConstructionImage { source, .. } = &self.backing else {
            return None;
        };
        Some(source)
    }

    #[expect(
        clippy::map_entry,
        reason = "entry requires mutable access and would copy an unchanged shared source-read map"
    )]
    pub(super) fn record_image_aggregate(
        &self,
        source: &Arc<SemanticStoresImage>,
        definition: Arc<AggregateDef>,
    ) -> Result<(), SemanticInputError> {
        if source.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if definition.source.is_none() || definition.instance_state().is_some() {
            return Ok(());
        }
        let id = definition.id;
        let SemanticRecordsBacking::ConstructionImage { member_facets, .. } = &self.backing else {
            return Ok(());
        };
        let selected_in_source = source
            .aggregates()
            .get(id)
            .is_some_and(|selected| Arc::ptr_eq(selected, &definition));
        let selected_in_support = try_borrow_records(member_facets)?
            .supporting_aggregate(id)
            .is_some_and(|selected| Arc::ptr_eq(selected, &definition));
        if !selected_in_source && !selected_in_support {
            return Ok(());
        }
        let key = SourceReadKey::ImageAggregate(id);
        let read = SourceRead::image_aggregate(Arc::clone(source), Arc::clone(&definition));
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        if pins
            .source
            .get(&key)
            .is_some_and(|previous| !previous.same_facet(&read))
            || pins
                .get(&id)
                .is_some_and(|previous| !Arc::ptr_eq(previous, &definition))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        pins.insert(id, definition);
        self.observe_source_read(key, &read);
        if !pins.source.contains_key(&key) {
            pins.source.insert(key, read);
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct PublishedSourceMembers(Arc<SourceMemberDefinition>);

fn content_coverage(
    owner: SemanticStoreOwnerId,
    namespace: &PublishedSourceNamespace,
    predecessor: &Arc<AggregateDef>,
    endpoint: &Arc<AggregateDef>,
    slots: &[PublishedSourceMember],
    definition: &Arc<AggregateDef>,
    checked_shape: Option<&super::SelectedMemberShape>,
    inputs: &crate::aggregates::AggregateFinalizationInputs,
    selected_aggregates: &BTreeMap<AggregateId, crate::aggregates::SelectedAggregateRecord>,
) -> (AggregateAllocations, AggregateCoverage) {
    let mut succession = Vec::new();
    if !namespace.publication.predecessor.source_complete && definition.source_complete {
        for record in [
            &namespace.publication.predecessor,
            namespace.definition(),
            predecessor,
            endpoint,
        ] {
            if record.id == definition.id && !Arc::ptr_eq(record, definition) {
                succession.push(Arc::clone(record));
            }
        }
        for slot in slots {
            if let SourceMemberProof::Slot {
                predecessor: previous,
                ..
            } = &slot.proof
            {
                for record in [previous, &slot.definition] {
                    if record.id == definition.id && !Arc::ptr_eq(record, definition) {
                        succession.push(Arc::clone(record));
                    }
                }
            }
        }
    }
    // The authenticated Shape can be a separate allocation from the writer's
    // base and slot endpoints. Readers of that exact incomplete Shape may
    // advance to the Content that closed it, not to a lookalike publication.
    if let Some(shape) = checked_shape.map(super::SelectedMemberShape::definition)
        && shape.id == definition.id
        && !shape.source_complete
        && definition.source_complete
    {
        succession.push(Arc::clone(shape));
    }
    let succession = AggregateAllocations::new(succession);
    let nested_content = || {
        selected_aggregates.iter().filter_map(|(id, selected)| {
            let crate::aggregates::SelectedAggregateRecord::Content(content) = selected else {
                return None;
            };
            (*id == content.aggregate_id()
                && content.namespace().owner == owner
                && content.is_committed())
            .then_some(content)
        })
    };
    let largest = nested_content().max_by_key(|content| content.0.coverage.aggregate_count());
    let mut coverage = largest
        .map(|content| content.0.coverage.clone())
        .unwrap_or_default();
    for content in nested_content() {
        // Selected content was committed before its parent prepared this proof.
        let already_retained = largest.is_some_and(|largest| {
            largest.same_publication(content)
                || matches!(
                    largest.0.selected_aggregates.get(&content.aggregate_id()),
                    Some(crate::aggregates::SelectedAggregateRecord::Content(retained))
                        if retained.same_publication(content)
                )
        });
        if !already_retained {
            coverage.extend(&content.0.coverage);
        }
    }
    for record in succession.iter() {
        coverage.insert(Arc::clone(record));
    }
    coverage.insert(Arc::clone(definition));
    for record in inputs.aggregates.values() {
        coverage.insert(Arc::clone(record));
    }
    (succession, coverage)
}

#[derive(Debug)]
#[cfg_attr(test, derive(Clone))]
struct SourceMemberDefinition {
    namespace: PublishedSourceNamespace,
    root: Arc<AggregateDef>,
    succession: AggregateAllocations,
    coverage: AggregateCoverage,
    definition: Arc<AggregateDef>,
    commit_revision: PublicationStamp,
    inputs: Arc<crate::aggregates::AggregateFinalizationInputs>,
    selected_aggregates: BTreeMap<AggregateId, crate::aggregates::SelectedAggregateRecord>,
    // Retain the original checking dependencies, including values not reachable
    // through the physical field types and active provisional back-edges.
    selected: Arc<SemanticInputReceipt>,
    // The writer's predecessor is provenance, not a current-record demand.
    checked_shape: Option<super::SelectedMemberShape>,
    member_inputs: BTreeMap<AggregateMemberId, Arc<crate::aggregates::AggregateFinalizationInputs>>,
}

fn source_member_type_is_ready_in(stores: &SemanticSourceStores, root: TypeId) -> bool {
    source_member_type_is_ready(
        &|ty| stores.types.get_shared(ty),
        &|id| {
            stores
                .aggregates
                .get(id)
                .is_some_and(|record| record.has_resolved_type_identity())
        },
        root,
    )
}

fn source_declaration_type_is_ready_in(
    stores: &SemanticSourceStores,
    declaration: &crate::AggregateDeclaration,
) -> bool {
    declaration.ty.final_type().is_some_and(|ty| {
        // A nested declaration can name its template itself; applications and
        // other declaration types still need their resolved nominal identity.
        let template_declaration = declaration.value
            == crate::AggregateDeclarationValue::NonConstant
            && stores.types.get_shared(ty).is_some_and(|ty| {
                matches!(ty.as_ref(), Type::Aggregate { definition, arguments }
                    if arguments.is_empty()
                        && stores.aggregates.get(*definition).is_some_and(|record|
                            !record.parameters.is_empty() && record.instance_state().is_none()))
            });
        template_declaration || source_member_type_is_ready_in(stores, ty)
    })
}

pub(crate) fn source_member_type_is_ready(
    lookup: &impl Fn(TypeId) -> Option<Arc<Type>>,
    aggregate_is_resolved: &impl Fn(AggregateId) -> bool,
    root: TypeId,
) -> bool {
    source_member_type_is_resolved(
        lookup,
        aggregate_is_resolved,
        root,
        SourceTypeRequirement::Ready,
    )
}

#[cfg(test)]
pub(crate) fn source_member_type_is_captured(
    lookup: &impl Fn(TypeId) -> Option<Arc<Type>>,
    root: TypeId,
) -> bool {
    // Capturing a template retains symbolic application structure; it does
    // not certify an instance type for publication as a ready member.
    source_member_type_is_resolved(lookup, &|_| true, root, SourceTypeRequirement::Captured)
}

/// A seed's symbolic extent that is not held by a generic binder must await
/// its authored Header. This does not classify other unresolved types or errors.
#[cfg(test)]
pub(crate) fn source_member_type_has_pending_extent(
    lookup: &impl Fn(TypeId) -> Option<Arc<Type>>,
    root: TypeId,
) -> bool {
    !source_member_type_is_resolved(
        lookup,
        &|_| true,
        root,
        SourceTypeRequirement::NoPendingExtent,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceTypeRequirement {
    Ready,
    Captured,
    NoPendingExtent,
}

fn source_member_type_is_resolved(
    lookup: &impl Fn(TypeId) -> Option<Arc<Type>>,
    aggregate_is_resolved: &impl Fn(AggregateId) -> bool,
    root: TypeId,
    requirement: SourceTypeRequirement,
) -> bool {
    let mut pending = vec![root];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let Some(record) = lookup(id) else {
            if requirement == SourceTypeRequirement::NoPendingExtent {
                continue;
            }
            return false;
        };
        if requirement == SourceTypeRequirement::NoPendingExtent {
            if matches!(record.as_ref(), Type::FixedArraySymbolic { generic: None, extent, .. }
                if !extent.has_binder())
            {
                return false;
            }
            record.for_each_direct_type_child(|child| pending.push(child));
            continue;
        }
        match record.as_ref() {
            Type::Aggregate { definition, .. } if !aggregate_is_resolved(*definition) => {
                return false;
            },
            Type::Parameter { .. } => {},
            Type::Unknown { .. } => return false,
            Type::DependentMember(_) if requirement == SourceTypeRequirement::Captured => {},
            Type::DependentMember(_) => return false,
            Type::FixedArraySymbolic {
                element,
                generic,
                extent,
                ..
            } if generic.is_some()
                || requirement == SourceTypeRequirement::Captured && extent.has_binder() =>
            {
                pending.push(*element);
            },
            Type::Error | Type::FixedArraySymbolic { .. } => return false,
            Type::Pointer { pointee, .. } => pending.push(*pointee),
            Type::FixedArray { element, .. }
            | Type::ArrayView { element }
            | Type::ResizableArray { element } => pending.push(*element),
            Type::Distinct { underlying, .. } => pending.push(*underlying),
            Type::Procedure {
                parameters,
                returns,
                ..
            } => {
                pending.extend(parameters.iter().map(|parameter| parameter.ty));
                pending.extend(returns.iter().copied());
            },
            _ => {},
        }
    }
    true
}

fn field_type_for_identity(
    definition: &AggregateDef,
    member: AggregateMemberId,
) -> Result<crate::FieldTypeSpec, SemanticInputError> {
    definition
        .field_records()
        .map_err(|error| SemanticInputError::MemberProductUnavailable {
            aggregate: definition.id,
            error,
        })?
        .iter()
        .find(|field| field.identity() == member)
        .map(crate::FieldMemberRef::type_spec)
        .ok_or(SemanticInputError::ChangedAggregateIdentity(definition.id))
}

fn source_member_slot_projection(
    base: &Arc<AggregateDef>,
    candidate: &AggregateDef,
    member: AggregateMemberId,
) -> Option<(Arc<AggregateDef>, TypeId)> {
    if !same_source_identity(base, candidate) {
        return None;
    }
    let base_fields = base.field_records().ok()?;
    let candidate_fields = candidate.field_records().ok()?;
    if base_fields.len() != candidate_fields.len() {
        return None;
    }
    let mut resolved_type = None;
    for (old, new) in base_fields.iter().zip(candidate_fields.iter()) {
        let (Some(old), Some(new)) = (old.as_template(), new.as_template()) else {
            return None;
        };
        if old.identity != new.identity || !same_member_record_metadata(old, new) {
            return None;
        }
        if old.identity == member {
            let crate::FieldTypeSpec::Known(ty) = new.payload.ty else {
                return None;
            };
            resolved_type = Some(ty);
        } else if old.payload.ty != new.payload.ty {
            return None;
        }
    }
    let resolved_type = resolved_type?;
    let mut output = base.as_ref().clone();
    let fields = base
        .template_fields()
        .ok()?
        .try_map_records(|record| {
            let mut field = record.payload.clone();
            if record.identity == member {
                field.ty = crate::FieldTypeSpec::Known(resolved_type);
            }
            Ok::<_, std::convert::Infallible>(field)
        })
        .ok()?;
    output.set_template_fields(fields);
    let output = if &output == base.as_ref() {
        Arc::clone(base)
    } else {
        Arc::new(output)
    };
    Some((output, resolved_type))
}

fn source_member_content_types_match(previous: &AggregateDef, next: &AggregateDef) -> bool {
    if !matches!(
        previous.key.kind,
        crate::AggregateKind::Struct | crate::AggregateKind::Union
    ) {
        return true;
    }
    let (Ok(previous_fields), Ok(next_fields)) = (previous.field_records(), next.field_records())
    else {
        return false;
    };
    previous_fields.len() == next_fields.len()
        && previous_fields
            .iter()
            .zip(next_fields.iter())
            .all(|(old, new)| {
                old.identity() == new.identity()
                    && match (old.as_template(), new.as_template()) {
                        (Some(old), Some(new)) => old.payload.ty == new.payload.ty,
                        _ => false,
                    }
            })
}

fn same_namespace(previous: &AggregateDef, next: &AggregateDef) -> bool {
    same_namespace_with_placement(previous, next, false)
}

fn same_namespace_with_placement(
    previous: &AggregateDef,
    next: &AggregateDef,
    allow_placement_resolution: bool,
) -> bool {
    same_source_identity(previous, next)
        && same_body_member_namespace(
            &previous.body_members,
            &next.body_members,
            allow_placement_resolution,
        )
        && same_member_product_namespace(
            &previous.interface_requirements,
            &next.interface_requirements,
        )
        && match (&previous.enum_members, &next.enum_members) {
            (crate::EnumMemberPublication::Pending, _) => true,
            (
                crate::EnumMemberPublication::Complete(previous),
                crate::EnumMemberPublication::Complete(next),
            ) => same_completed_enum_members(previous, next),
            _ => false,
        }
}

// Program-composed Context extent belongs to completed content, not authored identity.
fn same_source_identity(previous: &AggregateDef, next: &AggregateDef) -> bool {
    previous.has_same_source_identity(next)
}

fn same_body_member_namespace(
    previous: &crate::AggregateBodyMemberPublication,
    next: &crate::AggregateBodyMemberPublication,
    allow_placement_resolution: bool,
) -> bool {
    match (previous, next) {
        (crate::AggregateBodyMemberPublication::Pending, _) => true,
        (
            crate::AggregateBodyMemberPublication::Complete(previous),
            crate::AggregateBodyMemberPublication::Complete(next),
        ) => {
            previous.members().len() == next.members().len()
                && previous
                    .members()
                    .iter()
                    .zip(next.members())
                    .all(|(old, new)| match (old, new) {
                        (
                            crate::AggregateBodyMemberRecord::TemplateField(old),
                            crate::AggregateBodyMemberRecord::TemplateField(new),
                        ) => {
                            same_member_record_metadata(old, new)
                                && same_member_layout(
                                    &old.payload.layout,
                                    &new.payload.layout,
                                    allow_placement_resolution,
                                )
                                && old.payload.exposure == new.payload.exposure
                        },
                        (
                            crate::AggregateBodyMemberRecord::ConcreteField(old),
                            crate::AggregateBodyMemberRecord::ConcreteField(new),
                        ) => {
                            same_member_record_metadata(old, new)
                                && same_member_layout(
                                    &old.payload.layout,
                                    &new.payload.layout,
                                    allow_placement_resolution,
                                )
                                && old.payload.exposure == new.payload.exposure
                        },
                        (
                            crate::AggregateBodyMemberRecord::Associated {
                                record: old,
                                kind: old_kind,
                            },
                            crate::AggregateBodyMemberRecord::Associated {
                                record: new,
                                kind: new_kind,
                            },
                        ) => {
                            same_member_record_metadata(old, new)
                                && old_kind == new_kind
                                && matches!(
                                    (old.payload.value, new.payload.value),
                                    (
                                        crate::AggregateDeclarationValue::NonConstant,
                                        crate::AggregateDeclarationValue::NonConstant
                                    ) | (
                                        crate::AggregateDeclarationValue::Constant(_),
                                        crate::AggregateDeclarationValue::Constant(_)
                                    ) | (
                                        crate::AggregateDeclarationValue::Constant(_),
                                        crate::AggregateDeclarationValue::OwnedConstant
                                    ) | (
                                        crate::AggregateDeclarationValue::OwnedConstant,
                                        crate::AggregateDeclarationValue::Constant(_)
                                    ) | (
                                        crate::AggregateDeclarationValue::OwnedConstant,
                                        crate::AggregateDeclarationValue::OwnedConstant
                                    )
                                )
                        },
                        _ => false,
                    })
        },
        (
            crate::AggregateBodyMemberPublication::Complete(_),
            crate::AggregateBodyMemberPublication::Pending,
        ) => false,
    }
}

fn same_member_layout(
    previous: &crate::AggregateMemberLayout,
    next: &crate::AggregateMemberLayout,
    allow_placement_resolution: bool,
) -> bool {
    if previous.alignment != next.alignment {
        return false;
    }
    if previous.placement == next.placement {
        return true;
    }
    allow_placement_resolution
        && matches!(
            (&previous.placement, &next.placement),
            (
                crate::AggregateMemberPlacement::Authored(previous),
                crate::AggregateMemberPlacement::ResolvedSource {
                    authored: next, ..
                }
            ) if previous == next
        )
}

fn same_member_product_namespace<P>(
    previous: &crate::MemberProductPublication<P>,
    next: &crate::MemberProductPublication<P>,
) -> bool {
    match (previous, next) {
        (crate::MemberProductPublication::Pending, _) => true,
        (
            crate::MemberProductPublication::Complete(previous),
            crate::MemberProductPublication::Complete(next),
        ) => {
            previous.len() == next.len()
                && previous
                    .iter()
                    .zip(next)
                    .all(|(old, new)| same_member_record_metadata(old, new))
        },
        (
            crate::MemberProductPublication::Complete(_),
            crate::MemberProductPublication::Pending,
        ) => false,
    }
}

fn same_member_record_metadata<P>(
    previous: &crate::AggregateMemberRecord<P>,
    next: &crate::AggregateMemberRecord<P>,
) -> bool {
    previous.identity == next.identity
        && previous.name == next.name
        && previous.source == next.source
        && previous.origin == next.origin
        && previous.access == next.access
        && previous.notes == next.notes
}

fn same_enum_member_metadata(
    previous: &crate::AggregateEnumMember,
    next: &crate::AggregateEnumMember,
) -> bool {
    if same_member_record_metadata(previous, next) {
        return true;
    }
    let (
        crate::AggregateMemberSourceSite::TokenSource { owner, file },
        crate::AggregateMemberSourceSite::Source(source),
    ) = (&previous.source, &next.source)
    else {
        return false;
    };
    // Header-only enum admission has no HIR declaration identity. The completed
    // source body may replace that provisional site once, but only for the same
    // source member and value; later publications compare full HIR ownership.
    let identity_matches = previous.identity == next.identity;
    let owner_matches = *owner == previous.identity.source;
    let file_matches = file.is_none_or(|file| file == source.file);
    let name_matches = previous.name == next.name;
    let origin_matches = previous.origin == crate::AggregateMemberOrigin::Authored
        && next.origin == crate::AggregateMemberOrigin::Authored;
    let notes_match = previous.notes == next.notes;
    let value_matches = previous.payload == next.payload;
    let access_is_lexical =
        matches!(
            previous.access,
            crate::AggregateMemberAccessPolicy::Lexical(_)
        ) && matches!(next.access, crate::AggregateMemberAccessPolicy::Lexical(_));
    identity_matches
        && owner_matches
        && file_matches
        && name_matches
        && origin_matches
        && notes_match
        && value_matches
        && access_is_lexical
}

fn same_completed_enum_members(
    previous: &crate::CompletedEnumMembers,
    next: &crate::CompletedEnumMembers,
) -> bool {
    let same_using = previous.using_occurrences() == next.using_occurrences();
    let same_count = previous.members().len() == next.members().len();
    same_using
        && same_count
        && previous
            .members()
            .iter()
            .zip(next.members())
            .all(|(old, new)| same_enum_member_metadata(old, new) && old.payload == new.payload)
}

fn preserve_ready_members(
    namespace: &AggregateDef,
    definition: &AggregateDef,
    stores: &SemanticSourceStores,
    allow_placement_resolution: bool,
) -> Result<(), SourceMemberPublicationError> {
    let same_body_namespace =
        same_namespace_with_placement(namespace, definition, allow_placement_resolution);
    if namespace.parameters != definition.parameters
        || namespace.variadic != definition.variadic
        || namespace.underlying != definition.underlying
        || namespace.specified != definition.specified
        || !same_body_namespace
    {
        return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
    }
    let previous_fields = namespace.field_records().map_err(|error| {
        SourceMemberPublicationError::Input(SemanticInputError::MemberProductUnavailable {
            aggregate: namespace.id,
            error,
        })
    })?;
    let next_fields = definition.field_records().map_err(|error| {
        SourceMemberPublicationError::Input(SemanticInputError::MemberProductUnavailable {
            aggregate: definition.id,
            error,
        })
    })?;
    if previous_fields.len() != next_fields.len() {
        return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
    }
    for (old, new) in previous_fields.iter().zip(next_fields.iter()) {
        let (Some(old), Some(new)) = (old.as_template(), new.as_template()) else {
            return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
        };
        if !same_member_record_metadata(old, new)
            || !same_member_layout(
                &old.payload.layout,
                &new.payload.layout,
                allow_placement_resolution,
            )
            || old.payload.exposure != new.payload.exposure
        {
            return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
        }
        match old.payload.ty {
            crate::FieldTypeSpec::Known(previous)
                if source_member_type_is_ready_in(stores, previous)
                    && new.payload.ty != crate::FieldTypeSpec::Known(previous) =>
            {
                return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
            },
            crate::FieldTypeSpec::InferFromDefault(_) | crate::FieldTypeSpec::AwaitingOwner => {
                if let crate::FieldTypeSpec::Known(ty) = new.payload.ty
                    && !source_member_type_is_ready_in(stores, ty)
                {
                    return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
                }
            },
            _ => {},
        }
        match old.payload.initialization {
            crate::FieldInitializationSpec::DeclaredDefault(previous)
                if !matches!(
                    stores.constants.get(previous),
                    Some(ConstantValue::Error) | None
                ) && new.payload.initialization
                    != crate::FieldInitializationSpec::DeclaredDefault(previous) =>
            {
                return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
            },
            crate::FieldInitializationSpec::RetainedDefault(occurrence)
                if new.payload.initialization
                    != crate::FieldInitializationSpec::RetainedDefault(occurrence) =>
            {
                return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
            },
            _ => {},
        }
        if old.payload.union_tag.constant().is_some()
            && old.payload.union_tag != new.payload.union_tag
        {
            return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
        }
    }
    let old_members = namespace.associated_declarations().map_err(|error| {
        SourceMemberPublicationError::Input(SemanticInputError::MemberProductUnavailable {
            aggregate: namespace.id,
            error,
        })
    })?;
    let new_members = definition.associated_declarations().map_err(|error| {
        SourceMemberPublicationError::Input(SemanticInputError::MemberProductUnavailable {
            aggregate: definition.id,
            error,
        })
    })?;
    if old_members.len() != new_members.len() {
        return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
    }
    for (old, new) in old_members.iter().zip(new_members.iter()) {
        if !same_member_record_metadata(old, new)
            || source_declaration_type_is_ready_in(stores, &old.payload)
                && new.payload.ty != old.payload.ty
        {
            return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
        }
        if let crate::AggregateDeclarationValue::Constant(value) = old.payload.value
            && !matches!(
                stores.constants.get(value),
                Some(ConstantValue::Error) | None
            )
            && new.payload.value != crate::AggregateDeclarationValue::Constant(value)
        {
            return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
        }
    }
    if let (
        crate::InterfaceMemberPublication::Complete(old_members),
        crate::InterfaceMemberPublication::Complete(new_members),
    ) = (
        &namespace.interface_requirements,
        &definition.interface_requirements,
    ) {
        if old_members.len() != new_members.len() {
            return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
        }
        for (old, new) in old_members.iter().zip(new_members) {
            if !same_member_record_metadata(old, new)
                || source_member_type_is_ready_in(stores, old.payload.ty)
                    && new.payload.ty != old.payload.ty
            {
                return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
            }
        }
    } else if matches!(
        (
            &namespace.interface_requirements,
            &definition.interface_requirements
        ),
        (
            crate::InterfaceMemberPublication::Complete(_),
            crate::InterfaceMemberPublication::Pending
        )
    ) {
        return Err(SourceMemberPublicationError::NamespaceChanged(namespace.id));
    }
    Ok(())
}

fn require_complete_members(
    definition: &AggregateDef,
    stores: &SemanticSourceStores,
) -> Result<(), SourceMemberPublicationError> {
    if !definition.source_complete {
        return Err(SourceMemberPublicationError::PendingContent(definition.id));
    }
    let fields = definition.physical_field_records().map_err(|error| {
        SourceMemberPublicationError::Input(SemanticInputError::MemberProductUnavailable {
            aggregate: definition.id,
            error,
        })
    })?;
    if fields.is_some_and(|fields| {
        fields
            .iter()
            .any(|field| field.layout().placement.is_unresolved_authored())
    }) {
        return Err(SourceMemberPublicationError::PendingContent(definition.id));
    }
    if matches!(
        definition.key.kind,
        crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
    ) && !definition.enum_members().is_ok_and(|members| {
        members.members().iter().all(|member| {
            matches!(
                stores.constants.get(member.payload.value),
                Some(crate::ConstantValue::Integer(_))
            )
        })
    }) {
        return Err(SourceMemberPublicationError::PendingContent(definition.id));
    }
    let ready = |ty| source_member_type_is_ready_in(stores, ty);
    if definition.underlying.is_some_and(|ty| !ready(ty))
        || definition
            .union_tag
            .as_ref()
            .is_some_and(|tag| !ready(tag.ty) || tag.default == crate::UnionTagSpec::AwaitingOwner)
        || !definition.associated_declarations().is_ok_and(|members| {
            members.iter().all(|member| {
                member.payload.value == crate::AggregateDeclarationValue::OwnedConstant
                    || source_declaration_type_is_ready_in(stores, &member.payload)
            })
        })
        || !definition.interface_requirements().is_ok_and(|members| {
            members
                .iter()
                .all(|requirement| ready(requirement.payload.ty))
        })
    {
        return Err(SourceMemberPublicationError::PendingContent(definition.id));
    }
    let fields = definition.physical_field_records().map_err(|error| {
        SourceMemberPublicationError::Input(SemanticInputError::MemberProductUnavailable {
            aggregate: definition.id,
            error,
        })
    })?;
    if let Some(fields) = fields {
        for field in fields.iter() {
            if field.ty().is_none_or(|ty| !ready(ty))
                || matches!(
                    field.as_template(),
                    Some(crate::AggregateMemberRecord {
                        payload: crate::FieldSpec {
                            initialization: crate::FieldInitializationSpec::PerInstance(_)
                                | crate::FieldInitializationSpec::AwaitingOwner(_),
                            ..
                        },
                        ..
                    })
                )
            {
                return Err(SourceMemberPublicationError::PendingMember(Box::new(
                    field.identity(),
                )));
            }
        }
    }
    Ok(())
}

impl PublishedSourceMembers {
    fn owns_structural_content(&self, dependency: &Self) -> bool {
        self.0
            .inputs
            .structural_content
            .get(&dependency.aggregate_id())
            .is_some_and(|issued| issued.same_publication(dependency))
    }

    pub(super) fn committed_read(
        &self,
        owner: SemanticStoreOwnerId,
    ) -> Result<SourceRead, SemanticInputError> {
        if self.namespace().owner != owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !self.is_committed() {
            return Err(SemanticInputError::ChangedAggregate(self.aggregate_id()));
        }
        Ok(SourceRead::Content(SourceContentReadReceipt {
            publication: self.clone(),
        }))
    }

    pub(super) fn selected_inputs(&self) -> &SemanticInputReceipt {
        &self.0.selected
    }

    pub(crate) fn definition(&self) -> &Arc<AggregateDef> {
        &self.0.definition
    }

    pub fn aggregate_id(&self) -> AggregateId {
        self.0.definition.id
    }

    pub fn namespace(&self) -> &PublishedSourceNamespace {
        &self.0.namespace
    }

    /// Whether this committed Content owns this exact aggregate allocation.
    pub fn retains_committed_record(&self, record: &Arc<AggregateDef>) -> bool {
        self.is_committed() && Arc::ptr_eq(&self.0.definition, record)
    }

    /// Project an immediate default and its exact constant pin from this
    /// committed field publication. Recipes and reference-bearing values do not qualify.
    pub fn committed_scalar_default(
        &self,
        record: &Arc<AggregateDef>,
        member: AggregateMemberId,
        ty: TypeId,
    ) -> Option<(ConstId, SemanticInputReceipt)> {
        if !self.retains_committed_record(record) {
            return None;
        }
        self.owned_scalar_default(member, ty)
    }

    /// Select an immediate scalar from this publication's own lexical record.
    /// A composed placement may differ from that record; the consumer must
    /// separately authenticate the destination member and its type.
    pub fn owned_scalar_default(
        &self,
        member: AggregateMemberId,
        ty: TypeId,
    ) -> Option<(ConstId, SemanticInputReceipt)> {
        if !self.is_committed() {
            return None;
        }
        let field = self
            .definition()
            .field_records()
            .ok()?
            .get_by_identity(member)?;
        if field.ty() != Some(ty) {
            return None;
        }
        let id = field.default_value()?;
        let inputs = self.selected_inputs();
        let value = inputs
            .constants
            .iter()
            .find(|(key, _)| *key == id)
            .map(|(_, value)| value)
            .or_else(|| self.0.inputs.constants.get(&id))?;
        if !matches!(
            value.as_ref(),
            crate::ConstantValue::Bool(_)
                | crate::ConstantValue::Integer(_)
                | crate::ConstantValue::Character(_)
                | crate::ConstantValue::Float(_)
        ) {
            return None;
        }
        Some((id, SemanticInputReceipt {
            owner: inputs.owner,
            image_revision: inputs.image_revision,
            constants: vec![(id, Arc::clone(value))],
            types: Vec::new(),
            aggregates: Vec::new(),
            source_members: SourceReads::default(),
            nominal_aggregates: Vec::new(),
        }))
    }

    /// Read a named enum value directly from the definition owned by this Content.
    pub fn enum_member_value(
        &self,
        name: &str,
    ) -> Result<Option<crate::ConstId>, crate::MemberProductUnavailable> {
        self.0.definition.enum_member_value(name)
    }

    /// Project this Content publication's finalized concrete instance.
    ///
    /// Descriptive and partial source publications have no concrete completion
    /// receipt. The projection shares the exact definition and finalization
    /// inputs committed with this Content, independently of newer store records.
    pub fn finalized_instance_members(&self) -> Option<super::PublishedAggregateMembers> {
        let inputs = self.0.definition.instance_finalization_inputs()?;
        Some(super::PublishedAggregateMembers {
            owner: self.0.namespace.owner,
            definition: Arc::clone(&self.0.definition),
            inputs: Arc::clone(inputs),
        })
    }

    pub fn member(
        &self,
        member: AggregateMemberId,
    ) -> Result<PublishedSourceMember, SourceMemberPublicationError> {
        let ty = match field_type_for_identity(&self.0.definition, member)
            .map_err(SourceMemberPublicationError::Input)?
        {
            crate::FieldTypeSpec::Known(ty) => ty,
            crate::FieldTypeSpec::InferFromDefault(_) | crate::FieldTypeSpec::AwaitingOwner => {
                return Err(SourceMemberPublicationError::PendingMember(Box::new(
                    member,
                )));
            },
        };
        Ok(PublishedSourceMember {
            namespace: self.0.namespace.clone(),
            proof: SourceMemberProof::Content(Arc::clone(&self.0)),
            definition: Arc::clone(&self.0.definition),
            inputs: Arc::clone(&self.0.member_inputs[&member]),
            member,
            ty,
        })
    }

    pub fn same_publication(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(crate) fn identity(&self) -> *const () {
        Arc::as_ptr(&self.0).cast::<()>()
    }

    pub(crate) fn inputs_match_current_aggregates(
        &self,
        store: &crate::aggregates::AggregateStore,
        visited: &mut jai_base::HashSet<*const ()>,
    ) -> bool {
        let closed_enum = matches!(
            self.0.definition.key.kind,
            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
        ) && self.0.definition.enum_members().is_ok();
        if self
            .0
            .inputs
            .provisional_aggregates
            .iter()
            .any(|id| *id != self.aggregate_id())
            || !closed_enum
                && self
                    .0
                    .inputs
                    .provisional_aggregates
                    .contains(&self.aggregate_id())
        {
            return false;
        }
        if !self
            .0
            .inputs
            .structural_content
            .values()
            .all(|content| store.retains_structural_content(content, visited))
        {
            return false;
        }
        for (id, expected) in &self.0.inputs.aggregates {
            match self.0.selected_aggregates.get(id) {
                Some(crate::aggregates::SelectedAggregateRecord::Content(selected)) => {
                    if !store
                        .source_content_with_seen(*id, visited)
                        .is_some_and(|current| current.same_publication(selected))
                    {
                        return false;
                    }
                },
                Some(crate::aggregates::SelectedAggregateRecord::Provisional(provisional))
                    if closed_enum
                        && *id == self.aggregate_id()
                        && same_source_identity(
                            self.0.namespace.definition(),
                            provisional.as_ref(),
                        ) => {},
                Some(crate::aggregates::SelectedAggregateRecord::Provisional(_)) => return false,
                Some(crate::aggregates::SelectedAggregateRecord::Shape(shape)) => {
                    if !Arc::ptr_eq(shape.definition(), expected) {
                        return false;
                    }
                },
                Some(crate::aggregates::SelectedAggregateRecord::Image(_))
                | Some(crate::aggregates::SelectedAggregateRecord::Pinned(_))
                | None => {
                    if !store
                        .get(*id)
                        .is_some_and(|current| Arc::ptr_eq(current, expected))
                    {
                        return false;
                    }
                },
            }
        }
        self.0.inputs.nominal.iter().all(|(id, expected)| {
            store.get(*id).is_some_and(|current| {
                current.key == *expected.key() && current.source == expected.source()
            })
        })
    }

    fn is_committed(&self) -> bool {
        self.0.commit_revision.get().is_some() && self.0.namespace.is_committed()
    }

    fn mark_committed(&self, revision: u64) {
        self.0.commit_revision.commit(revision);
        if !self.0.namespace.is_committed() {
            self.0.namespace.mark_committed(revision);
        }
    }

    /// Verify this committed publication against the installed receiver facets.
    pub(super) fn authenticates_image(
        &self,
        source: &Arc<SemanticStoresImage>,
        facets: &MemberFacets,
    ) -> bool {
        let aggregate = self.aggregate_id();
        let is_enum = matches!(
            self.definition().key.kind,
            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
        );
        // Closed publication issues the namespace and content together, so its
        // namespace already describes the output rather than the content root.
        let namespace_matches = facets
            .namespace(aggregate)
            .is_some_and(|namespace| namespace.same_publication(self.namespace()))
            || is_enum
                && source
                    .aggregates()
                    .get(aggregate)
                    .is_some_and(|definition| Arc::ptr_eq(definition, &self.0.root));
        !(!self.is_committed()
            || self.namespace().owner != source.owner_id()
            || !facets
                .source_content(aggregate)
                .is_some_and(|publication| publication.same_publication(self))
            || !namespace_matches
            || (source
                .aggregates()
                .issued_source_content(aggregate)
                .is_some_and(|publication| !publication.same_publication(self))))
    }

    pub(super) fn closes_shape(&self, shape: &super::SelectedMemberShape) -> bool {
        self.is_committed()
            && self
                .0
                .checked_shape
                .as_ref()
                .is_some_and(|checked| checked.same_issuance(shape))
    }

    /// Certify the issued closer of an exact already-selected source record.
    /// This does not read Content or establish its readiness in another scope.
    pub(super) fn seals_exact_record(
        &self,
        owner: SemanticStoreOwnerId,
        record: &Arc<AggregateDef>,
    ) -> bool {
        self.namespace().owner == owner
            && Arc::ptr_eq(self.definition(), record)
            && self.is_committed()
            && self.0.checked_shape.is_some()
    }

    /// The completed unit record backs its original lexical Namespace read.
    /// This proves provenance, not physical selection.
    fn backs_selected_namespace(
        &self,
        record: &Arc<AggregateDef>,
        namespace: &super::SelectedMemberNamespace,
    ) -> bool {
        let publication = self.namespace();
        Arc::ptr_eq(record, self.definition())
            && self.is_committed()
            && publication.is_committed()
            && namespace.issued_by_source_namespace(
                publication.owner,
                publication.publication.claim,
                publication.definition(),
            )
    }

    /// Content can close its writer's incomplete Shape pin, not replace an
    /// independent physical selection. The writer proof identifies the predecessor.
    pub(super) fn accepts_shape_pin(
        &self,
        shape: &super::SelectedMemberShape,
        pin: &Arc<AggregateDef>,
    ) -> bool {
        Arc::ptr_eq(pin, self.definition())
            || (!pin.source_complete
                && Arc::ptr_eq(pin, shape.definition())
                && self.closes_shape(shape))
    }

    pub(crate) fn proves_aggregate_transition(&self, previous: &AggregateDef) -> bool {
        self.is_committed() && self.0.succession.contains(previous)
    }
}

fn source_member_slot_chain_reaches(
    root: &Arc<AggregateDef>,
    slots: &[PublishedSourceMember],
    endpoint: &Arc<AggregateDef>,
) -> bool {
    let mut members = BTreeSet::new();
    if slots.iter().any(|slot| {
        !Arc::ptr_eq(slot.namespace.definition(), root)
            || !slot.is_committed()
            || !matches!(&slot.proof, SourceMemberProof::Slot { .. })
            || !members.insert(slot.member)
            || !same_source_identity(root, slot.definition.as_ref())
            || !field_type_for_identity(&slot.definition, slot.member)
                .is_ok_and(|ty| ty == crate::FieldTypeSpec::Known(slot.ty))
    }) {
        return false;
    }
    let mut current = Arc::clone(root);
    let mut remaining = vec![true; slots.len()];
    let mut remaining_count = slots.len();
    while remaining_count != 0 {
        let mut advanced = false;
        for (index, slot) in slots.iter().enumerate() {
            if !remaining[index] {
                continue;
            }
            let SourceMemberProof::Slot { predecessor, .. } = &slot.proof else {
                return false;
            };
            if !Arc::ptr_eq(predecessor, &current) {
                continue;
            }
            if !Arc::ptr_eq(predecessor, &slot.definition) {
                if advanced {
                    return false;
                }
                current = Arc::clone(&slot.definition);
                advanced = true;
            }
            remaining[index] = false;
            remaining_count -= 1;
            if advanced {
                break;
            }
        }
        if !advanced && remaining_count != 0 {
            return false;
        }
    }
    Arc::ptr_eq(&current, endpoint)
}

#[derive(Clone, Debug)]
pub struct PublishedSourceMember {
    namespace: PublishedSourceNamespace,
    proof: SourceMemberProof,
    definition: Arc<AggregateDef>,
    inputs: Arc<crate::aggregates::AggregateFinalizationInputs>,
    member: AggregateMemberId,
    ty: TypeId,
}

#[derive(Clone, Debug)]
enum SourceMemberProof {
    Slot {
        predecessor: Arc<AggregateDef>,
        stamp: Arc<PublicationStamp>,
    },
    Content(Arc<SourceMemberDefinition>),
}

impl PublishedSourceMember {
    pub fn namespace(&self) -> &PublishedSourceNamespace {
        &self.namespace
    }

    pub fn aggregate_id(&self) -> AggregateId {
        self.definition.id
    }

    pub fn member(&self) -> AggregateMemberId {
        self.member
    }

    pub fn ty(&self) -> TypeId {
        self.ty
    }

    pub fn same_publication(&self, other: &Self) -> bool {
        self.member == other.member
            && self.ty == other.ty
            && self.namespace.same_publication(&other.namespace)
            && self.inputs.same_records(&other.inputs)
            && Arc::ptr_eq(&self.definition, &other.definition)
            && match (&self.proof, &other.proof) {
                (
                    SourceMemberProof::Slot {
                        predecessor: left,
                        stamp: a,
                    },
                    SourceMemberProof::Slot {
                        predecessor: right,
                        stamp: b,
                    },
                ) => Arc::ptr_eq(left, right) && Arc::ptr_eq(a, b),
                (SourceMemberProof::Content(left), SourceMemberProof::Content(right)) => {
                    Arc::ptr_eq(left, right)
                },
                (SourceMemberProof::Slot { .. }, SourceMemberProof::Content(_))
                | (SourceMemberProof::Content(_), SourceMemberProof::Slot { .. }) => false,
            }
    }

    fn stamp(&self) -> &PublicationStamp {
        match &self.proof {
            SourceMemberProof::Slot { stamp, .. } => stamp,
            SourceMemberProof::Content(content) => &content.commit_revision,
        }
    }

    fn is_committed(&self) -> bool {
        self.namespace.is_committed() && self.stamp().get().is_some()
    }

    fn mark_committed(&self, revision: u64) {
        self.stamp().commit(revision);
    }

    fn proves_aggregate_transition(&self, previous: &AggregateDef) -> bool {
        if !self.is_committed() {
            return false;
        }
        match &self.proof {
            SourceMemberProof::Slot { predecessor, .. } => {
                Arc::as_ptr(predecessor) == std::ptr::from_ref(previous)
                    && !std::ptr::eq(predecessor.as_ref(), self.definition.as_ref())
            },
            SourceMemberProof::Content(content) => {
                PublishedSourceMembers(Arc::clone(content)).proves_aggregate_transition(previous)
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MemberFacetKey {
    SelectedShape(AggregateId),
    CompletedComposition(AggregateId),
    SelectedNamespace(AggregateId),
    Instance(AggregateId),
    SourceNamespace(AggregateId),
    SourceMember(AggregateId, AggregateMemberId),
    ProvisionalAggregate(AggregateId),
    SourceContent(AggregateId),
    SupportingAggregate(AggregateId),
}

#[derive(Clone, Debug)]
enum MemberFacet {
    /// An unpublished source-body root which shadows the predecessor image.
    SelectedShape(super::SelectedMemberShape),
    CompletedComposition(super::CompletedMemberComposition),
    SelectedNamespace(SelectedNamespaceView),
    Instance(PublishedAggregateMembers),
    SourceNamespace(PublishedSourceNamespace),
    SourceMember(PublishedSourceMember),
    ProvisionalAggregate(Arc<AggregateDef>),
    SourceContent(PublishedSourceMembers),
    SupportingAggregate(Arc<AggregateDef>),
}

#[derive(Clone, Debug)]
struct SelectedNamespaceView {
    input: super::SelectedMemberNamespace,
    definition: Arc<AggregateDef>,
    types: imbl::OrdMap<AggregateMemberId, Arc<super::SelectedMemberType>>,
}

/// Immutable admitted facets shared across construction previews, seals and
/// resumed scopes. Updating an admission path does not copy unrelated proof
/// payloads or the selected-member tables of neighboring namespaces.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemberFacets(
    imbl::OrdMap<MemberFacetKey, Arc<MemberFacet>>,
    imbl::OrdMap<(crate::AggregateKind, jai_base::Symbol), imbl::OrdSet<AggregateId>>,
);

#[derive(Clone, Copy)]
enum MemberInputScope<'a> {
    Ordinary,
    Content(&'a PublishedSourceMembers),
    Namespace(&'a super::SelectedMemberNamespace),
    Shape(&'a super::SelectedMemberShape),
}

impl MemberFacets {
    fn facet(&self, key: &MemberFacetKey) -> Option<&MemberFacet> {
        self.0.get(key).map(Arc::as_ref)
    }

    fn admit_member_inputs<'inputs>(
        &mut self,
        inputs: impl IntoIterator<Item = &'inputs SemanticInputReceipt>,
        scope: MemberInputScope<'_>,
        state: &StoreState,
        source: &Arc<SemanticStoresImage>,
        receipt: &mut SemanticInputReceipt,
        admitted: &mut jai_base::HashSet<*const ()>,
    ) -> Result<(), SemanticInputError> {
        for original in inputs {
            let mut inputs = original.clone();
            inputs.image_revision = Some(source.revision());
            for (key, input) in &original.source_members {
                // Content admission has already authenticated the writer's
                // structural closure. Do not select its lexical Content on
                // behalf of a receiver that has not read it independently.
                if let MemberInputScope::Content(writer) = scope
                    && let SourceRead::Content(content) = input
                    && writer.owns_structural_content(content.publication())
                {
                    inputs.source_members.remove(key);
                    continue;
                }
                if let MemberInputScope::Namespace(composed) = scope {
                    let predecessor = match input {
                        SourceRead::SelectedNamespace(namespace)
                            if composed.retains_lexical_namespace(namespace) =>
                        {
                            Some((namespace.required_inputs(), namespace.selected_inputs()))
                        },
                        SourceRead::SelectedMemberType(member)
                            if composed.retains_lexical_member_type(member) =>
                        {
                            Some((member.required_inputs(), member.selected_inputs()))
                        },
                        _ => None,
                    };
                    if let Some((required, selected)) = predecessor {
                        // Authenticate the issuer's predecessor, but leave its
                        // phase-local read in the composition's retained proof.
                        // Its dependencies still enter this reader normally.
                        input.authenticate_live(state, source.owner_id())?;
                        self.admit_member_inputs(
                            std::iter::once(required).chain(selected),
                            MemberInputScope::Ordinary,
                            state,
                            source,
                            receipt,
                            admitted,
                        )?;
                        inputs.source_members.remove(key);
                        continue;
                    }
                }
                // A producer may have selected both the checked Shape and the
                // resulting Content. Replaying that receipt authenticates the
                // original Shape in its own scope; it does not select that
                // predecessor as the receiving construction's current record.
                if let (SourceReadKey::SelectedShape(id), SourceRead::SelectedShape(shape)) =
                    (key, input)
                    && matches!(original.source_members.get(&SourceReadKey::Content(*id)),
                        Some(SourceRead::Content(content)) if content.publication.closes_shape(shape))
                {
                    input.authenticate_live(state, source.owner_id())?;
                    inputs.source_members.remove(key);
                    continue;
                }
                self.admit_selected_read_in_shape(
                    input,
                    match scope {
                        MemberInputScope::Shape(shape) => Some(shape),
                        _ => None,
                    },
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
            }
            inputs.source_members.refresh_for_image(source, self)?;
            jai_telemetry::count(jai_telemetry::Work::MemberInputReceiptMerges, 1);
            receipt.merge_selected(&inputs)?;
        }
        Ok(())
    }

    pub(super) fn selected_namespace(
        &self,
        id: AggregateId,
    ) -> Option<&super::SelectedMemberNamespace> {
        match self.facet(&MemberFacetKey::SelectedNamespace(id))? {
            MemberFacet::SelectedNamespace(view) => Some(&view.input),
            _ => unreachable!("selected namespace facet key"),
        }
    }

    pub(super) fn selected_namespace_view(&self, id: AggregateId) -> Option<&Arc<AggregateDef>> {
        match self.facet(&MemberFacetKey::SelectedNamespace(id))? {
            MemberFacet::SelectedNamespace(view) => Some(&view.definition),
            _ => unreachable!("selected namespace facet key"),
        }
    }

    pub(super) fn selected_member_type(
        &self,
        id: AggregateId,
        member: AggregateMemberId,
    ) -> Option<&super::SelectedMemberType> {
        match self.facet(&MemberFacetKey::SelectedNamespace(id))? {
            MemberFacet::SelectedNamespace(view) => view.types.get(&member).map(Arc::as_ref),
            _ => unreachable!("selected member type facet key"),
        }
    }

    pub(super) fn namespace_types(
        &self,
        id: AggregateId,
    ) -> impl Iterator<Item = &super::SelectedMemberType> {
        self.facet(&MemberFacetKey::SelectedNamespace(id))
            .into_iter()
            .flat_map(|value| match value {
                MemberFacet::SelectedNamespace(view) => view.types.values().map(Arc::as_ref),
                _ => unreachable!("selected namespace facet key"),
            })
    }

    pub(super) fn selected_shape(&self, id: AggregateId) -> Option<&super::SelectedMemberShape> {
        match self.facet(&MemberFacetKey::SelectedShape(id))? {
            MemberFacet::SelectedShape(shape) => Some(shape),
            _ => unreachable!("selected shape facet key"),
        }
    }

    /// Remove only the lexical Shape the completed writer actually advanced.
    /// A sibling selection remains installed and will refuse ordinary admission.
    pub(super) fn remove_observed_lexical_shape(
        &mut self,
        completed: &super::CompletedMemberComposition,
    ) {
        let id = completed.definition().id;
        if self
            .selected_shape(id)
            .is_some_and(|shape| completed.retains_observed_lexical_shape(shape))
        {
            self.0.remove(&MemberFacetKey::SelectedShape(id));
        }
    }

    pub(super) fn insert_selected_shape(&mut self, shape: super::SelectedMemberShape) {
        self.insert_if_absent(
            MemberFacetKey::SelectedShape(shape.definition().id),
            MemberFacet::SelectedShape(shape),
        );
    }

    pub(super) fn completed_composition(
        &self,
        id: AggregateId,
    ) -> Option<&super::CompletedMemberComposition> {
        match self.facet(&MemberFacetKey::CompletedComposition(id))? {
            MemberFacet::CompletedComposition(completed) => Some(completed),
            _ => unreachable!("completed composition facet key"),
        }
    }

    pub(super) fn insert_completed_composition(
        &mut self,
        completed: super::CompletedMemberComposition,
    ) {
        self.insert_if_absent(
            MemberFacetKey::CompletedComposition(completed.definition().id),
            MemberFacet::CompletedComposition(completed),
        );
    }

    fn insert_if_absent(&mut self, key: MemberFacetKey, facet: MemberFacet) {
        if !self.0.contains_key(&key) {
            self.0.insert(key, Arc::new(facet));
        }
    }

    /// Join an issued source product into a captured construction. The product,
    /// not an equal root allocation, supplies the authority and dependency closure.
    pub(super) fn admit_selected_read(
        &mut self,
        read: &SourceRead,
        state: &StoreState,
        source: &Arc<SemanticStoresImage>,
        receipt: &mut SemanticInputReceipt,
        admitted: &mut jai_base::HashSet<*const ()>,
    ) -> Result<(), SemanticInputError> {
        self.admit_selected_read_in_shape(read, None, state, source, receipt, admitted)
    }

    /// Replay a direct shape receipt with its already authenticated enclosing shape.
    /// Only the exact retained namespace may use that shape's backing authority.
    fn admit_selected_read_in_shape(
        &mut self,
        read: &SourceRead,
        enclosing_shape: Option<&super::SelectedMemberShape>,
        state: &StoreState,
        source: &Arc<SemanticStoresImage>,
        receipt: &mut SemanticInputReceipt,
        admitted: &mut jai_base::HashSet<*const ()>,
    ) -> Result<(), SemanticInputError> {
        // The set is scoped to this admission while the source and live store
        // remain fixed. An admitted publication has already passed these checks.
        if let SourceRead::Content(content) = read
            && admitted.contains(&content.publication.identity())
        {
            return Ok(());
        }
        read.authenticate_live(state, source.owner_id())?;
        match read {
            SourceRead::SelectedNamespace(namespace) => {
                let id = namespace.definition().id;
                if self.selected_shape(id).is_some_and(|shape| !shape.uses_namespace(namespace)) || source.aggregates().get(id)
                        .is_some_and(|record| {
                            !namespace.admits_backing(record)
                                // The immutable image may already contain the
                                // Content written through this exact Namespace.
                                // It supplies backing, not another selected facet.
                                && !source.aggregates().issued_source_content(id).is_some_and(|content| {
                                    content.backs_selected_namespace(record, namespace)
                                })
                                // A scoped receipt can return a namespace the
                                // construction already admitted via this exact
                                // Shape. Replay retains that backing proof;
                                // it must not select a different namespace.
                                && !enclosing_shape.or_else(|| {
                                    self.selected_namespace(id)
                                        .filter(|prior| prior.same_selection(namespace))
                                        .and_then(|_| self.selected_shape(id))
                                }).is_some_and(|shape| {
                                    shape.uses_namespace(namespace) && shape.admits_backing(record)
                                })
                        })
                    || self
                        .selected_namespace(id)
                        .is_some_and(|previous| !previous.same_selection(namespace))
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                self.admit_member_inputs(
                    std::iter::once(namespace.required_inputs()).chain(namespace.selected_inputs()),
                    MemberInputScope::Namespace(namespace),
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                self.insert_if_absent(
                    MemberFacetKey::SelectedNamespace(id),
                    MemberFacet::SelectedNamespace(SelectedNamespaceView {
                        input: namespace.clone(),
                        definition: Arc::clone(namespace.definition()),
                        types: imbl::OrdMap::new(),
                    }),
                );
            },
            SourceRead::SelectedMemberType(member) => {
                self.admit_selected_read_in_shape(
                    &SourceRead::SelectedNamespace(member.namespace().clone()),
                    enclosing_shape,
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                let id = member.namespace().definition().id;
                if self
                    .selected_member_type(id, member.member())
                    .is_some_and(|previous| !previous.same_selection(member))
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                self.admit_member_inputs(
                    std::iter::once(member.required_inputs()).chain(member.selected_inputs()),
                    MemberInputScope::Ordinary,
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                let MemberFacet::SelectedNamespace(view) = self
                    .0
                    .get_mut(&MemberFacetKey::SelectedNamespace(id))
                    .map(Arc::make_mut)
                    .expect("admitted selected namespace")
                else {
                    unreachable!("selected namespace facet key");
                };
                view.definition = member.apply_to(&view.definition)?;
                if !view.types.contains_key(&member.member()) {
                    view.types.insert(member.member(), Arc::new(member.clone()));
                }
            },
            SourceRead::SelectedShape(shape) => {
                let id = shape.definition().id;
                let backing_matches = source
                    .aggregates()
                    .get(id)
                    .is_none_or(|record| shape.admits_backing(record));
                if !backing_matches
                    || self
                        .selected_shape(id)
                        .is_some_and(|previous| !previous.same_issuance(shape))
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                self.admit_member_inputs(
                    std::iter::once(shape.required_inputs()).chain(shape.selected_inputs()),
                    MemberInputScope::Shape(shape),
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                self.insert_selected_shape(shape.clone());
            },
            SourceRead::Namespace(read) => {
                let id = read.aggregate_id();
                if self
                    .namespace(id)
                    .is_some_and(|old| !old.same_publication(&read.namespace))
                    || !read.namespace.is_committed()
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                self.insert_if_absent(
                    MemberFacetKey::SourceNamespace(id),
                    MemberFacet::SourceNamespace(read.namespace.clone()),
                );
            },
            SourceRead::Content(content) => {
                let publication = &content.publication;
                let id = publication.aggregate_id();
                let matches_backing = !source.aggregates().get(id).is_some_and(|captured| {
                    captured.source_complete
                        && !Arc::ptr_eq(captured, publication.definition())
                        && !live_namespace_succeeds(state, publication.definition(), captured)
                }) && !source
                    .aggregates()
                    .issued_source_content(id)
                    .is_some_and(|old| !old.same_publication(publication));
                if !matches_backing
                    || state
                        .stores
                        .aggregates
                        .issued_source_content(id)
                        .is_some_and(|old| !old.same_publication(publication))
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                if !admitted.insert(publication.identity()) {
                    return Ok(());
                }
                self.retain_source_body_facets(
                    publication.namespace().clone(),
                    publication.clone(),
                )?;
                for (id, record) in &publication.0.selected_aggregates {
                    let crate::aggregates::SelectedAggregateRecord::Pinned(pin) = record else {
                        continue;
                    };
                    let Some(SourceRead::SelectedShape(shape)) = publication
                        .0
                        .selected
                        .source_members
                        .get(&SourceReadKey::SelectedShape(*id))
                    else {
                        continue;
                    };
                    if let Some(proof) = state.stores.aggregates.installed_composition(*id)
                        && Arc::ptr_eq(proof.definition(), pin)
                        && proof.completes(shape)
                    {
                        if self.completed_composition(*id).is_some_and(|previous| {
                            !Arc::ptr_eq(previous.definition(), pin) || !previous.completes(shape)
                        }) {
                            return Err(SemanticInputError::ChangedAggregate(*id));
                        }
                        self.insert_completed_composition(proof.clone());
                    }
                }
                self.admit_member_inputs(
                    std::iter::once(publication.0.selected.as_ref()),
                    MemberInputScope::Content(publication),
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                for selected in publication.0.selected_aggregates.values() {
                    if let crate::aggregates::SelectedAggregateRecord::Content(dependency) =
                        selected
                    {
                        if publication.owns_structural_content(dependency) {
                            // This is the typed copy of the same writer proof,
                            // not a second selection to export to the receiver.
                            continue;
                        }
                        let read = SourceRead::Content(SourceContentReadReceipt {
                            publication: dependency.clone(),
                        });
                        self.admit_selected_read(&read, state, source, receipt, admitted)?;
                        receipt
                            .source_members
                            .insert(SourceReadKey::Content(dependency.aggregate_id()), read);
                    }
                }
                receipt.merge_selected(&source_helper_receipt(source, &publication.0.inputs))?;
            },
            SourceRead::Member(member) => {
                self.admit_selected_read(
                    &SourceRead::Namespace(member.namespace.clone()),
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                if let SourceMemberOrigin::Completion(publication) = &member.origin {
                    let id = member.aggregate_id();
                    if !publication.is_committed()
                        || self
                            .completed_member(id, member.member)?
                            .is_some_and(|old| !old.same_publication(publication))
                    {
                        return Err(SemanticInputError::ChangedAggregate(id));
                    }
                    self.insert_if_absent(
                        MemberFacetKey::SourceMember(id, member.member),
                        MemberFacet::SourceMember(publication.clone()),
                    );
                    receipt.merge_selected(&source_helper_receipt(source, &publication.inputs))?;
                }
            },
            SourceRead::ProvisionalContent(content) => {
                self.admit_selected_read(
                    &SourceRead::Namespace(content.namespace.clone()),
                    state,
                    source,
                    receipt,
                    admitted,
                )?;
                let id = content.aggregate_id();
                let key = MemberFacetKey::ProvisionalAggregate(id);
                if let Some(existing) = self.facet(&key) {
                    let MemberFacet::ProvisionalAggregate(previous) = existing else {
                        unreachable!("provisional aggregate facet key");
                    };
                    if !Arc::ptr_eq(previous, &content.definition) {
                        return Err(SemanticInputError::ChangedAggregate(id));
                    }
                } else {
                    self.insert_if_absent(
                        key,
                        MemberFacet::ProvisionalAggregate(Arc::clone(&content.definition)),
                    );
                }
            },
            SourceRead::ImageAggregate(_) => {},
        }
        Ok(())
    }

    pub(super) fn from_source_contents(
        owner: SemanticStoreOwnerId,
        contents: impl IntoIterator<Item = PublishedSourceMembers>,
    ) -> Result<Self, SemanticInputError> {
        let mut facets = Self::default();
        for content in contents {
            jai_base::BuildCounters::add_current(jai_base::BuildCounter::SourceFacetEntries, 1);
            if content.namespace().owner != owner {
                return Err(SemanticInputError::DifferentOwner);
            }
            if !content.is_committed() {
                return Err(SemanticInputError::ChangedAggregate(content.aggregate_id()));
            }
            facets.retain_source_body_facets(content.namespace().clone(), content)?;
        }
        Ok(facets)
    }

    pub(super) fn get(&self, id: &AggregateId) -> Option<&PublishedAggregateMembers> {
        match self.facet(&MemberFacetKey::Instance(*id))? {
            MemberFacet::Instance(publication) => Some(publication),
            _ => unreachable!("instance member facet key"),
        }
    }

    pub(super) fn insert_instance(&mut self, publication: PublishedAggregateMembers) {
        for (id, definition) in &publication.inputs.aggregates {
            self.insert_if_absent(
                MemberFacetKey::SupportingAggregate(*id),
                MemberFacet::SupportingAggregate(Arc::clone(definition)),
            );
        }
        self.insert_if_absent(
            MemberFacetKey::Instance(publication.aggregate_id()),
            MemberFacet::Instance(publication),
        );
    }

    fn namespace(&self, id: AggregateId) -> Option<&PublishedSourceNamespace> {
        match self.facet(&MemberFacetKey::SourceNamespace(id))? {
            MemberFacet::SourceNamespace(namespace) => Some(namespace),
            _ => unreachable!("source namespace facet key"),
        }
    }

    fn source_member(
        &self,
        aggregate: AggregateId,
        member: AggregateMemberId,
    ) -> Option<&PublishedSourceMember> {
        match self.facet(&MemberFacetKey::SourceMember(aggregate, member))? {
            MemberFacet::SourceMember(member) => Some(member),
            _ => unreachable!("source member facet key"),
        }
    }

    fn completed_member(
        &self,
        aggregate: AggregateId,
        member: AggregateMemberId,
    ) -> Result<Option<PublishedSourceMember>, SemanticInputError> {
        if let Some(publication) = self.source_member(aggregate, member) {
            return Ok(Some(publication.clone()));
        }
        self.source_content(aggregate)
            .map(|publication| {
                publication
                    .member(member)
                    .map_err(|_| SemanticInputError::ChangedAggregateIdentity(aggregate))
            })
            .transpose()
    }

    /// A sparse construction may have admitted compiler ABI Content after
    /// its source image was frozen. Only an unambiguous committed ABI issuer
    /// can supply the missing canonical key; ordinary source names cannot.
    pub(super) fn compiler_abi_content(
        &self,
        kind: crate::AggregateKind,
        name: &str,
    ) -> Option<AggregateId> {
        let ids = self.1.get(&(kind, jai_base::Symbol::lookup(name)?))?;
        if ids.len() == 1 {
            ids.iter().next().copied()
        } else {
            None
        }
    }

    fn abi_key(
        content: &PublishedSourceMembers,
    ) -> Option<(crate::AggregateKind, jai_base::Symbol)> {
        let def = content.definition();
        let crate::NominalDefinitionIdentity::CompilerAbi { kind, name } = def.source?.identity
        else {
            return None;
        };
        (content.is_committed()
            && def.template.is_none()
            && def.key.source_fingerprint == 0
            && def.key.kind == kind
            && def.key.qualified_name == name.as_str())
        .then_some((kind, name))
    }

    pub(super) fn source_content(&self, aggregate: AggregateId) -> Option<&PublishedSourceMembers> {
        match self.facet(&MemberFacetKey::SourceContent(aggregate))? {
            MemberFacet::SourceContent(publication) => Some(publication),
            _ => unreachable!("source content facet key"),
        }
    }

    /// Whether the reader would reopen the composition's exact lexical
    /// publication rather than a separate Content selection.
    pub(super) fn retains_composition_predecessor(
        &self,
        composition: &super::CompletedMemberComposition,
    ) -> bool {
        let id = composition.definition().id;
        self.source_content(id).is_some_and(|content| {
            content.is_committed()
                && self
                    .namespace(id)
                    .is_none_or(|namespace| namespace.same_publication(content.namespace()))
                && composition.retains_lexical_content(content)
        })
    }

    fn retain_source_body_facets(
        &mut self,
        namespace: PublishedSourceNamespace,
        content: PublishedSourceMembers,
    ) -> Result<(), SemanticInputError> {
        let aggregate = namespace.definition().id;
        let namespace_key = MemberFacetKey::SourceNamespace(aggregate);
        if self
            .namespace(aggregate)
            .is_some_and(|existing| !existing.same_publication(&namespace))
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(aggregate));
        }
        let content_key = MemberFacetKey::SourceContent(aggregate);
        if self
            .source_content(aggregate)
            .is_some_and(|existing| !existing.same_publication(&content))
        {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        self.insert_if_absent(namespace_key, MemberFacet::SourceNamespace(namespace));
        if self.source_content(aggregate).is_none() {
            if let Some(key) = Self::abi_key(&content) {
                self.1.entry(key).or_default().insert(aggregate);
            }
            self.0
                .insert(content_key, Arc::new(MemberFacet::SourceContent(content)));
        }
        Ok(())
    }

    fn provisional_aggregate(&self, id: AggregateId) -> Option<&Arc<AggregateDef>> {
        match self.facet(&MemberFacetKey::ProvisionalAggregate(id))? {
            MemberFacet::ProvisionalAggregate(definition) => Some(definition),
            _ => unreachable!("provisional source aggregate facet key"),
        }
    }

    pub(super) fn supporting_aggregate(&self, id: AggregateId) -> Option<&Arc<AggregateDef>> {
        match self.facet(&MemberFacetKey::SupportingAggregate(id))? {
            MemberFacet::SupportingAggregate(definition) => Some(definition),
            _ => unreachable!("supporting aggregate facet key"),
        }
    }

    pub(super) fn aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregate_record_ref(id).cloned()
    }

    pub(super) fn aggregate_record_ref(&self, id: AggregateId) -> Option<&Arc<AggregateDef>> {
        self.completed_composition(id)
            .map(super::CompletedMemberComposition::definition)
            .or_else(|| {
                self.selected_shape(id)
                    .map(super::SelectedMemberShape::definition)
            })
            .or_else(|| self.selected_namespace_view(id))
            .or_else(|| self.get(&id).map(|publication| &publication.definition))
            .or_else(|| {
                self.source_content(id)
                    .map(|publication| &publication.0.definition)
            })
            .or_else(|| self.provisional_aggregate(id))
            .or_else(|| self.supporting_aggregate(id))
    }

    /// Select the physical record for an authenticated dependency receipt, not
    /// the receiver's member-checking view. Content can discharge that demand
    /// when the other admitted facet is its exact checked predecessor.
    pub(super) fn admitted_dependency_record(
        &self,
        id: AggregateId,
        reads: &SourceReads,
    ) -> Option<&Arc<AggregateDef>> {
        let current = self.aggregate_record_ref(id);
        if let Some(SourceRead::Content(read)) = reads.get(&SourceReadKey::Content(id))
            && let Some(content) = self.source_content(id)
            && content.same_publication(&read.publication)
            && (self.selected_shape(id).is_some_and(|shape| {
                current.is_some_and(|record| Arc::ptr_eq(record, shape.definition()))
                    && content.closes_shape(shape)
            }) || matches!(
                reads.get(&SourceReadKey::SelectedNamespace(id)),
                Some(SourceRead::SelectedNamespace(namespace))
                    if self.selected_namespace(id).is_some_and(|selected| selected.same_read(namespace))
                        && self.selected_namespace_view(id).is_some_and(|view| {
                            current.is_some_and(|record| Arc::ptr_eq(record, view))
                        })
                        && content.backs_selected_namespace(content.definition(), namespace)
            ))
        {
            return Some(content.definition());
        }
        current
    }

    pub(super) fn records(&self) -> impl Iterator<Item = &Arc<AggregateDef>> {
        self.0
            .values()
            .map(Arc::as_ref)
            .filter_map(|facet| match facet {
                MemberFacet::SelectedShape(shape) => Some(shape.definition()),
                MemberFacet::CompletedComposition(completed) => Some(completed.definition()),
                MemberFacet::SelectedNamespace(view) => Some(&view.definition),
                MemberFacet::Instance(publication) => Some(&publication.definition),
                MemberFacet::SourceContent(publication) => Some(&publication.0.definition),
                MemberFacet::ProvisionalAggregate(definition) => Some(definition),
                MemberFacet::SupportingAggregate(definition) => Some(definition),
                MemberFacet::SourceMember(_) | MemberFacet::SourceNamespace(_) => None,
            })
            .filter(|record| {
                self.completed_composition(record.id)
                    .map(super::CompletedMemberComposition::definition)
                    .or_else(|| {
                        self.selected_shape(record.id)
                            .map(super::SelectedMemberShape::definition)
                    })
                    .or_else(|| self.selected_namespace_view(record.id))
                    .is_none_or(|selected| Arc::ptr_eq(selected, record))
            })
    }
}

fn source_helper_receipt(
    source: &SemanticStoresImage,
    inputs: &crate::aggregates::AggregateFinalizationInputs,
) -> SemanticInputReceipt {
    SemanticInputReceipt {
        owner: source.owner_id(),
        image_revision: Some(source.revision()),
        types: inputs
            .types
            .iter()
            .map(|(id, value)| (*id, Arc::clone(value)))
            .collect(),
        constants: inputs
            .constants
            .iter()
            .map(|(id, value)| (*id, Arc::clone(value)))
            .collect(),
        aggregates: inputs
            .aggregates
            .iter()
            .map(|(id, value)| (*id, Arc::clone(value)))
            .collect(),
        nominal_aggregates: inputs
            .nominal
            .iter()
            .map(|(id, value)| {
                let (key, source) = value.identity();
                (*id, key, source)
            })
            .collect(),
        source_members: SourceReads::default(),
    }
}

pub(super) fn selected_image_aggregate_record<'a>(
    id: AggregateId,
    pinned: Option<&'a Arc<AggregateDef>>,
    provisional: Option<&'a Arc<AggregateDef>>,
    image: Option<&'a Arc<AggregateDef>>,
    facets: &'a MemberFacets,
    original: &'a crate::AggregateStore,
) -> Option<&'a Arc<AggregateDef>> {
    pinned
        .or_else(|| {
            facets
                .selected_shape(id)
                .map(super::SelectedMemberShape::definition)
                .or_else(|| facets.selected_namespace_view(id))
        })
        .or(provisional)
        .or(image)
        .or_else(|| facets.aggregate_record_ref(id))
        .or_else(|| {
            original.get(id).filter(|record| {
                record.instance_state().is_none_or(|state| {
                    matches!(state, crate::AggregateInstanceState::Finalized(_))
                })
            })
        })
}

#[derive(Clone, Debug)]
pub enum SourceMemberPublication {
    Namespace(PublishedSourceNamespace),
    Slot(PublishedSourceMember),
    Members(PublishedSourceMembers),
    ClosedMembers(PublishedSourceMembers),
}

impl SourceMemberPublication {
    fn mark_committed(&self, revision: u64) {
        match self {
            Self::Namespace(namespace) => namespace.mark_committed(revision),
            Self::Slot(member) => member.mark_committed(revision),
            Self::Members(members) | Self::ClosedMembers(members) => {
                members.mark_committed(revision)
            },
        }
    }

    fn is_committed(&self) -> bool {
        match self {
            Self::Namespace(namespace) => namespace.is_committed(),
            Self::Slot(member) => member.is_committed(),
            Self::Members(content) | Self::ClosedMembers(content) => content.is_committed(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceMemberPublicationError {
    Storage(Box<AggregateWriteError>),
    Input(SemanticInputError),
    Dependencies(AggregateFinalizationInputReason),
    NotSourceAggregate,
    NamespaceChanged(AggregateId),
    PendingMember(Box<AggregateMemberId>),
    PendingContent(AggregateId),
    ConstructionInputCaptured(AggregateId),
    OwnerBusy,
    OwnerPoisoned,
}

impl From<crate::AggregateFinalizeRefusal> for SourceMemberPublicationError {
    fn from(error: crate::AggregateFinalizeRefusal) -> Self {
        match error {
            crate::AggregateFinalizeRefusal::OwnerBusy => Self::OwnerBusy,
            crate::AggregateFinalizeRefusal::OwnerPoisoned => Self::OwnerPoisoned,
            crate::AggregateFinalizeRefusal::WrongOwner => {
                Self::Input(SemanticInputError::DifferentOwner)
            },
            crate::AggregateFinalizeRefusal::InputChanged(reason) => Self::Dependencies(reason),
            crate::AggregateFinalizeRefusal::SelectedInput(selected) => {
                Self::Input(selected.error().clone())
            },
        }
    }
}

impl std::fmt::Display for SourceMemberPublicationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(error) => std::fmt::Display::fmt(error, formatter),
            Self::Input(error) => std::fmt::Display::fmt(error, formatter),
            Self::Dependencies(error) => std::fmt::Display::fmt(error, formatter),
            Self::NotSourceAggregate => {
                formatter.write_str("publication requires a source aggregate")
            },
            Self::NamespaceChanged(_) => {
                formatter.write_str("the aggregate source namespace changed")
            },
            Self::PendingMember(_) => formatter.write_str("a source member is still pending"),
            Self::PendingContent(_) => {
                formatter.write_str("aggregate source content is still pending")
            },
            Self::ConstructionInputCaptured(_) => {
                formatter.write_str("the construction selected its own unfinished source content")
            },
            Self::OwnerBusy => formatter.write_str("source publication owner is busy"),
            Self::OwnerPoisoned => formatter.write_str("source publication owner is poisoned"),
        }
    }
}

#[derive(Clone, Copy)]
pub enum SourcePublicationRequest<'a> {
    Namespace,
    Slot {
        namespace: &'a PublishedSourceNamespace,
        member: AggregateMemberId,
    },
    ClosedMembers {
        shape: Option<&'a SemanticInputReceipt>,
    },
    Members {
        namespace: &'a PublishedSourceNamespace,
        slots: &'a [PublishedSourceMember],
        structural: Option<&'a StructuralSourceMembers>,
    },
}

/// Committed Content used only by the original source writer's declared-type
/// walk. A read already selected before that walk retains its stronger role.
pub struct StructuralSourceMembers {
    independent: SemanticInputReceipt,
    reached: BTreeMap<AggregateId, PublishedSourceMembers>,
}

impl StructuralSourceMembers {
    pub fn new(independent: SemanticInputReceipt) -> Self {
        Self {
            independent,
            reached: BTreeMap::new(),
        }
    }

    /// Read the original declaration's Content without converting its selected
    /// witness into a claim on the consumer's physical layout.
    pub fn read(
        &mut self,
        records: &SemanticRecords<'_>,
        id: AggregateId,
    ) -> Result<Option<SourceContentRead>, SemanticInputError> {
        records.read_source_content(id, true, Some(self))
    }

    fn retain(&mut self, publication: &PublishedSourceMembers) {
        let id = publication.aggregate_id();
        if publication.is_committed() && !self.independent.selects_whole_or_content(id) {
            self.reached
                .entry(id)
                .or_insert_with(|| publication.clone());
        }
    }

    fn selections(&self, selected: &SemanticInputReceipt) -> BTreeSet<AggregateId> {
        if selected.owner != self.independent.owner
            || selected.image_revision != self.independent.image_revision
        {
            return BTreeSet::new();
        }
        self.reached.iter().filter_map(|(&id, publication)| {
            (!selected.selects_whole_or_shape(id)
                && matches!(selected.source_members.get(&SourceReadKey::Content(id)),
                    Some(SourceRead::Content(read)) if publication.same_publication(read.publication())))
                .then_some(id)
        }).collect()
    }
}

impl SemanticInputReceipt {
    fn selects_whole_or_shape(&self, id: AggregateId) -> bool {
        self.aggregates
            .binary_search_by_key(&id, |(id, _)| *id)
            .is_ok()
            || [
                SourceReadKey::SelectedShape(id),
                SourceReadKey::ImageAggregate(id),
                SourceReadKey::ProvisionalContent(id),
            ]
            .into_iter()
            .any(|key| self.source_members.contains_key(&key))
    }

    fn selects_whole_or_content(&self, id: AggregateId) -> bool {
        self.selects_whole_or_shape(id) || self.contains_source_content(id)
    }
}

#[derive(Clone, Copy)]
enum SourcePublicationAcquisition {
    Try,
    Wait,
}

enum PreparedSourceFacts {
    Existing(SourceMemberPublication),
    Namespace,
    Slot(Arc<crate::aggregates::AggregateFinalizationInputs>),
    Members {
        inputs: Arc<crate::aggregates::AggregateFinalizationInputs>,
        member_inputs:
            BTreeMap<AggregateMemberId, Arc<crate::aggregates::AggregateFinalizationInputs>>,
    },
}

impl SemanticStoreOwner {
    /// Transfer an issued concrete reservation into the elected canonical
    /// source-member writer. Refusal retains the same move-only reservation.
    pub fn edit_reserved_source_members(
        &self,
        reservation: Box<crate::AggregateInstanceReservation>,
        selected: &SemanticInputReceipt,
    ) -> Result<Box<AggregateWriteDraft>, SourceMemberConstructionRefusal> {
        let admitted = (|| {
            let mut state = self.state.stores.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => SourceMemberPublicationError::OwnerBusy,
                std::sync::TryLockError::Poisoned(_) => SourceMemberPublicationError::OwnerPoisoned,
            })?;
            authenticate_selected_records(&state, self.owner_id(), selected)
                .map_err(SourceMemberPublicationError::Input)?;
            let receipt = reservation.receipt();
            let base = state
                .stores
                .aggregates
                .get(reservation.id())
                .cloned()
                .ok_or(SourceMemberPublicationError::NotSourceAggregate)?;
            if receipt.owner_id() != self.owner_id()
                || !Arc::ptr_eq(&base, reservation.shell())
                || base.instance_state()
                    != Some(crate::AggregateInstanceState::Constructing(
                        reservation.key(),
                    ))
                || base.instance_context() != Some(reservation.context())
                || base.source.is_none()
            {
                return Err(SourceMemberPublicationError::NotSourceAggregate);
            }
            if state
                .aggregate_claims
                .get(&reservation.id())
                .is_some_and(Option::is_some)
            {
                return Err(SourceMemberPublicationError::Storage(Box::new(
                    AggregateWriteError::Busy(reservation.id()),
                )));
            }
            let template = reservation.template();
            let backing = if matches!(
                template.key.kind,
                crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
            ) {
                template.underlying.and_then(|backing| {
                    selected_source_enum_backing(
                        &state.stores.types,
                        reservation.context(),
                        backing,
                    )
                })
            } else {
                None
            };
            let claim = AggregateClaimId::fresh();
            state.aggregate_claims.insert(reservation.id(), Some(claim));
            Ok((claim, base, backing))
        })();
        match admitted {
            Ok((claim, base, backing)) => {
                let mut definition = reservation.member_writer_seed();
                // Namespace and the sequence must agree before either uses
                // the backing as a storage type. Unresolved seeds stay unresolved.
                if let Some(backing) = backing {
                    definition.underlying = Some(backing);
                }
                Ok(Box::new(AggregateWriteDraft {
                    owner: self.clone(),
                    id: reservation.id(),
                    claim,
                    claim_root: Arc::clone(&base),
                    base,
                    definition: Some(definition),
                    active: true,
                    checked_member_shape: None,
                    issued_namespace: None,
                    member_authority: super::AggregateMemberAuthority::Concrete(
                        super::ConcreteMemberAuthority::Building(
                            reservation.begin_member_completion(),
                        ),
                    ),
                }))
            },
            Err(reason) => Err(SourceMemberConstructionRefusal {
                reservation,
                reason,
            }),
        }
    }

    fn source_publication_guard(
        &self,
        acquisition: SourcePublicationAcquisition,
    ) -> Result<StoreStateGuard<'_>, SourceMemberPublicationError> {
        match acquisition {
            SourcePublicationAcquisition::Try => {
                self.state.stores.try_lock().map_err(|error| match error {
                    std::sync::TryLockError::WouldBlock => SourceMemberPublicationError::OwnerBusy,
                    std::sync::TryLockError::Poisoned(_) => {
                        SourceMemberPublicationError::OwnerPoisoned
                    },
                })
            },
            SourcePublicationAcquisition::Wait => self
                .state
                .stores
                .lock()
                .map_err(|_| SourceMemberPublicationError::OwnerPoisoned),
        }
    }

    /// Acquire the publication transaction without executing frontend code under it.
    /// The caller must not retain another store lease across this operation.
    pub fn prepare_source_publication(
        &self,
        draft: Box<AggregateWriteDraft>,
        request: SourcePublicationRequest<'_>,
        selected: &SemanticInputReceipt,
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        self.prepare_source_member_publication(
            draft,
            request,
            selected,
            SourcePublicationAcquisition::Wait,
        )
    }

    pub fn source_body_input_receipt(
        &self,
        records: &SemanticRecords<'_>,
        construction: &AggregateWriteDraft,
    ) -> Result<SemanticInputReceipt, SourceMemberPublicationError> {
        if self.owner_id() != records.owner || !self.same_owner(&construction.owner) {
            return Err(SourceMemberPublicationError::Input(
                SemanticInputError::DifferentOwner,
            ));
        }
        let selected = records.source_body_input_receipt(construction);
        let state = self.state.stores.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => SourceMemberPublicationError::OwnerBusy,
            std::sync::TryLockError::Poisoned(_) => SourceMemberPublicationError::OwnerPoisoned,
        })?;
        validate_source_draft(&state, self.owner_id(), construction, &selected)?;
        Ok(selected)
    }

    pub fn source_body_records<'a>(
        &self,
        records: &'a SemanticRecords<'a>,
        construction: &'a AggregateWriteDraft,
        resolved_member_types: BTreeMap<
            (
                jai_base::SourceOwnerIdentity<jai_base::UnitId>,
                jai_base::FileId,
                crate::LogicalDeclarationIdentity,
            ),
            TypeId,
        >,
    ) -> Result<crate::SourceBodyRecords<'a>, SourceMemberPublicationError> {
        self.source_body_input_receipt(records, construction)?;
        Ok(crate::SourceBodyRecords {
            records,
            definition: construction.shared_definition(),
            resolved_member_types,
        })
    }

    pub fn edit_source_members(
        &self,
        aggregate: AggregateId,
        selected: &SemanticInputReceipt,
    ) -> Result<Box<AggregateWriteDraft>, SourceMemberPublicationError> {
        let mut state = self.state.stores.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => SourceMemberPublicationError::OwnerBusy,
            std::sync::TryLockError::Poisoned(_) => SourceMemberPublicationError::OwnerPoisoned,
        })?;
        authenticate_selected_records(&state, self.owner_id(), selected)
            .map_err(SourceMemberPublicationError::Input)?;
        let base = state
            .stores
            .aggregates
            .get(aggregate)
            .cloned()
            .ok_or_else(|| {
                SourceMemberPublicationError::Storage(Box::new(AggregateWriteError::Missing(
                    aggregate,
                )))
            })?;
        if base.source.is_none()
            || (base.instance_state().is_some() && !base.is_unapplied_constructor())
            || (!base.parameters.is_empty() && !base.is_unapplied_constructor())
            || !matches!(
                base.key.kind,
                crate::AggregateKind::Struct
                    | crate::AggregateKind::Union
                    | crate::AggregateKind::Enum
                    | crate::AggregateKind::EnumFlags
            )
        {
            return Err(SourceMemberPublicationError::NotSourceAggregate);
        }
        if state
            .aggregate_claims
            .get(&aggregate)
            .is_some_and(Option::is_some)
        {
            return Err(SourceMemberPublicationError::Storage(Box::new(
                AggregateWriteError::Busy(aggregate),
            )));
        }
        let claim = AggregateClaimId::fresh();
        state.aggregate_claims.insert(aggregate, Some(claim));
        let mut definition = (*base).clone();
        if matches!(
            base.key.kind,
            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
        ) && let Some(context) = base.constructor_context()
            && let Some(source) = context.source_context()
            && let Some(template) = base
                .template
                .and_then(|id| source.source_image().stores().aggregates().get(id))
            && let Some(backing) = template.underlying
        {
            // The checked backing belongs to descriptive Shape,
            // independently of the integer sequence. Resolve enclosing type
            // binders from the exact capture, never from a default own value.
            definition.underlying =
                selected_source_enum_backing(&state.stores.types, context, backing);
        }
        Ok(Box::new(AggregateWriteDraft {
            owner: self.clone(),
            id: aggregate,
            claim,
            definition: Some(definition),
            claim_root: Arc::clone(&base),
            base,
            active: true,
            checked_member_shape: None,
            issued_namespace: None,
            member_authority: super::AggregateMemberAuthority::Source,
        }))
    }

    pub fn prepare_source_namespace(
        &self,
        draft: Box<AggregateWriteDraft>,
        selected: &SemanticInputReceipt,
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        self.prepare_source_member_publication(
            draft,
            SourcePublicationRequest::Namespace,
            selected,
            SourcePublicationAcquisition::Try,
        )
    }

    pub fn prepare_closed_source_members(
        &self,
        draft: Box<AggregateWriteDraft>,
        selected: &SemanticInputReceipt,
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        self.prepare_source_member_publication(
            draft,
            SourcePublicationRequest::ClosedMembers { shape: None },
            selected,
            SourcePublicationAcquisition::Try,
        )
    }

    /// Close the writer against its admitted Shape without replaying that prerequisite as
    /// a current record for downstream Content readers.
    pub fn prepare_checked_source_members(
        &self,
        draft: Box<AggregateWriteDraft>,
        selected: &SemanticInputReceipt,
        shape: &SemanticInputReceipt,
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        self.prepare_source_member_publication(
            draft,
            SourcePublicationRequest::ClosedMembers { shape: Some(shape) },
            selected,
            SourcePublicationAcquisition::Try,
        )
    }

    pub fn prepare_source_members(
        &self,
        draft: Box<AggregateWriteDraft>,
        namespace: &PublishedSourceNamespace,
        selected: &SemanticInputReceipt,
        slots: &[PublishedSourceMember],
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        self.prepare_source_member_publication(
            draft,
            SourcePublicationRequest::Members {
                namespace,
                slots,
                structural: None,
            },
            selected,
            SourcePublicationAcquisition::Try,
        )
    }

    pub fn prepare_source_member_slot(
        &self,
        draft: Box<AggregateWriteDraft>,
        namespace: &PublishedSourceNamespace,
        member: AggregateMemberId,
        selected: &SemanticInputReceipt,
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        self.prepare_source_member_publication(
            draft,
            SourcePublicationRequest::Slot { namespace, member },
            selected,
            SourcePublicationAcquisition::Try,
        )
    }

    fn prepare_source_member_publication(
        &self,
        mut draft: Box<AggregateWriteDraft>,
        request: SourcePublicationRequest<'_>,
        selected: &SemanticInputReceipt,
        acquisition: SourcePublicationAcquisition,
    ) -> Result<PreparedSourceMemberPublication, SourceMemberPublicationRefusal> {
        if !self.same_owner(&draft.owner) {
            return Err(SourceMemberPublicationRefusal {
                input: draft,
                reason: SourceMemberPublicationError::Storage(Box::new(
                    AggregateWriteError::DifferentOwner,
                )),
            });
        }
        let independent = selected;
        let (selected, checked_shape) = match request {
            SourcePublicationRequest::ClosedMembers { shape: Some(shape) } => {
                let mut selected = independent.clone();
                let result = selected.merge_selected(shape).and_then(|()| {
                    match shape
                        .source_members
                        .get(&SourceReadKey::SelectedShape(draft.id))
                    {
                        Some(SourceRead::SelectedShape(shape))
                            if shape.uses_writer_namespace(&draft) =>
                        {
                            Ok(shape.clone())
                        },
                        _ => Err(SemanticInputError::ChangedAggregate(draft.id)),
                    }
                });
                match result {
                    Ok(shape) => (std::borrow::Cow::Owned(selected), Some(shape)),
                    Err(reason) => {
                        return Err(SourceMemberPublicationRefusal {
                            input: draft,
                            reason: SourceMemberPublicationError::Input(reason),
                        });
                    },
                }
            },
            SourcePublicationRequest::Members { .. } => (
                std::borrow::Cow::Borrowed(independent),
                draft.checked_member_shape.clone(),
            ),
            _ => (std::borrow::Cow::Borrowed(independent), None),
        };
        let selected = selected.as_ref();
        // The strict merge and writer check above authenticated this exact
        // prerequisite. Keep it in the writer proof, not in either form of
        // the independent inputs (the receipt or its typed aggregate map).
        let own_shape = SourceReadKey::SelectedShape(draft.id);
        let independent = match (&checked_shape, independent.source_members.get(&own_shape)) {
            (Some(shape), Some(SourceRead::SelectedShape(observed)))
                if matches!(request, SourcePublicationRequest::ClosedMembers { .. }) =>
            {
                if !observed.same_issuance(shape) {
                    let id = draft.id;
                    return Err(SourceMemberPublicationRefusal {
                        input: draft,
                        reason: SourceMemberPublicationError::Input(
                            SemanticInputError::ChangedAggregate(id),
                        ),
                    });
                }
                let mut inputs = independent.clone();
                inputs.source_members.remove(&own_shape);
                std::borrow::Cow::Owned(inputs)
            },
            _ => std::borrow::Cow::Borrowed(independent),
        };
        let slot_projection = match request {
            SourcePublicationRequest::Slot { member, .. } => {
                source_member_slot_projection(&draft.base, draft.definition(), member)
            },
            _ => None,
        };
        let owner_id = self.owner_id();
        let state = match self.source_publication_guard(acquisition) {
            Ok(state) => state,
            Err(reason) => {
                return Err(SourceMemberPublicationRefusal {
                    input: draft,
                    reason,
                });
            },
        };
        let validation = (|| {
            validate_source_draft(&state, owner_id, &draft, selected)?;
            if let Some(shape) = &checked_shape {
                if matches!(request, SourcePublicationRequest::Members { .. }) {
                    authenticate_selected_records(&state, owner_id, &shape.read_receipt())
                        .map_err(SourceMemberPublicationError::Input)?;
                }
                if !shape.definition().same_member_shape(draft.definition()) {
                    return Err(SourceMemberPublicationError::Input(
                        SemanticInputError::ChangedAggregate(draft.id),
                    ));
                }
            }
            let selected_aggregates =
                selected_aggregate_records(selected, &state.stores.aggregates)
                    .map_err(SourceMemberPublicationError::Input)?;
            // Reuse unchanged Content only if it already closes the requested
            // Shape. A later Shape can use the same completed aggregate record
            // without being the predecessor retained by that Content.
            if draft.definition() == draft.base.as_ref()
                && let Some(content) = state
                    .stores
                    .aggregates
                    .issued_source_content(draft.id)
                    .filter(|content| {
                        Arc::ptr_eq(content.definition(), &draft.base)
                            && checked_shape
                                .as_ref()
                                .is_none_or(|shape| content.closes_shape(shape))
                            && content
                                .0
                                .inputs
                                .authenticate_current_source_content(
                                    &state.stores.aggregates,
                                    &state.stores.types,
                                    &state.stores.constants,
                                    &selected_aggregates,
                                )
                                .is_ok()
                    })
            {
                if let SourcePublicationRequest::Members {
                    namespace, slots, ..
                } = request
                    && (!namespace.same_publication(content.namespace())
                        || !slots
                            .iter()
                            .all(|slot| slot.namespace.same_publication(namespace)))
                {
                    return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
                }
                let publication = match request {
                    SourcePublicationRequest::Namespace => {
                        SourceMemberPublication::Namespace(content.namespace().clone())
                    },
                    SourcePublicationRequest::Members { .. } => {
                        SourceMemberPublication::Members(content.clone())
                    },
                    SourcePublicationRequest::ClosedMembers { .. } => {
                        SourceMemberPublication::ClosedMembers(content.clone())
                    },
                    SourcePublicationRequest::Slot { namespace, member } => {
                        if !namespace.same_publication(content.namespace()) {
                            return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
                        }
                        SourceMemberPublication::Slot(content.member(member)?)
                    },
                };
                return Ok((
                    PreparedSourceFacts::Existing(publication),
                    selected_aggregates,
                ));
            }
            if selected.captures_source_body_content(draft.id) {
                return Err(SourceMemberPublicationError::ConstructionInputCaptured(
                    draft.id,
                ));
            }
            let namespace = match request {
                SourcePublicationRequest::Members { namespace, .. }
                | SourcePublicationRequest::Slot { namespace, .. } => Some(namespace),
                _ => None,
            };
            match request {
                SourcePublicationRequest::Members {
                    namespace, slots, ..
                } => {
                    if !slots
                        .iter()
                        .all(|slot| slot.namespace.same_publication(namespace))
                        || !source_member_slot_chain_reaches(
                            namespace.definition(),
                            slots,
                            &draft.base,
                        )
                    {
                        return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
                    }
                },
                SourcePublicationRequest::ClosedMembers { .. } => {},
                SourcePublicationRequest::Namespace | SourcePublicationRequest::Slot { .. } => {},
            }
            let allow_placement_resolution =
                matches!(request, SourcePublicationRequest::Members { .. });
            if let Some(namespace) = namespace {
                if namespace.owner != owner_id {
                    return Err(SourceMemberPublicationError::Input(
                        SemanticInputError::DifferentOwner,
                    ));
                }
                preserve_ready_members(
                    namespace.definition(),
                    draft.definition(),
                    &state.stores,
                    allow_placement_resolution,
                )?;
                preserve_ready_members(
                    &draft.base,
                    draft.definition(),
                    &state.stores,
                    allow_placement_resolution,
                )?;
            }
            match request {
                SourcePublicationRequest::Namespace => {
                    Ok((PreparedSourceFacts::Namespace, selected_aggregates))
                },
                SourcePublicationRequest::Slot { member, .. } => {
                    if slot_projection.is_none() {
                        return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
                    }
                    draft
                        .definition()
                        .field_member_by_identity(member)
                        .map_err(|error| {
                            SourceMemberPublicationError::Input(
                                SemanticInputError::MemberProductUnavailable {
                                    aggregate: draft.id,
                                    error,
                                },
                            )
                        })?
                        .and_then(|member| member.ty())
                        .filter(|ty| source_member_type_is_ready_in(&state.stores, *ty))
                        .ok_or_else(|| {
                            SourceMemberPublicationError::PendingMember(Box::new(member))
                        })?;
                    let inputs =
                        crate::aggregates::AggregateFinalizationInputs::capture_member_type(
                            draft.definition(),
                            member,
                            &selected_aggregates,
                            &state.stores.aggregates,
                            &state.stores.types,
                            &state.stores.constants,
                        )
                        .map_err(SourceMemberPublicationError::Dependencies)?;
                    Ok((
                        PreparedSourceFacts::Slot(Arc::new(inputs)),
                        selected_aggregates,
                    ))
                },
                SourcePublicationRequest::Members { .. }
                | SourcePublicationRequest::ClosedMembers { .. } => {
                    if let SourcePublicationRequest::Members { slots, .. } = request {
                        let fields =
                            draft
                                .definition()
                                .physical_field_records()
                                .map_err(|error| {
                                    SourceMemberPublicationError::Input(
                                        SemanticInputError::MemberProductUnavailable {
                                            aggregate: draft.id,
                                            error,
                                        },
                                    )
                                })?;
                        if let Some(fields) = fields {
                            for field in fields.iter() {
                                let member = field.identity();
                                let ready = field.ty().is_some_and(|ty| {
                                    source_member_type_is_ready_in(&state.stores, ty)
                                });
                                if !ready && !slots.iter().any(|slot| slot.member() == member) {
                                    return Err(SourceMemberPublicationError::PendingMember(
                                        Box::new(member),
                                    ));
                                }
                            }
                        }
                    }
                    require_complete_members(draft.definition(), &state.stores)?;
                    if let SourcePublicationRequest::Members { slots, .. } = request
                        && !slots.is_empty()
                        && !source_member_content_types_match(&draft.base, draft.definition())
                    {
                        return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
                    }
                    if matches!(request, SourcePublicationRequest::ClosedMembers { .. })
                        && matches!(
                            draft.base.key.kind,
                            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
                        )
                        && let Some(SourceRead::Content(previous)) = selected
                            .source_members
                            .get(&SourceReadKey::Content(draft.id))
                        && let crate::EnumMemberPublication::Complete(previous) =
                            &previous.definition().enum_members
                        && !matches!(
                            &draft.definition().enum_members,
                            crate::EnumMemberPublication::Complete(current)
                                if same_completed_enum_members(previous, current)
                        )
                    {
                        return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
                    }
                    let structural = match request {
                        SourcePublicationRequest::Members {
                            structural: Some(structural),
                            ..
                        } => structural.selections(selected),
                        _ => BTreeSet::new(),
                    };
                    let inputs = if structural.is_empty() {
                        crate::aggregates::AggregateFinalizationInputs::capture_definition(
                            draft.definition(),
                            &selected_aggregates,
                            &state.stores.aggregates,
                            &state.stores.types,
                            &state.stores.constants,
                        )
                    } else {
                        crate::aggregates::AggregateFinalizationInputs::capture_source_definition(
                            draft.definition(),
                            &selected_aggregates,
                            &state.stores.aggregates,
                            &state.stores.types,
                            &state.stores.constants,
                            &structural,
                        )
                    }
                    .map_err(SourceMemberPublicationError::Dependencies)?;
                    for (aggregate, definition) in &inputs.aggregates {
                        if definition.field_records().is_ok_and(|fields| {
                            fields.iter().any(|member| {
                                member.ty().is_none_or(|ty| {
                                    !source_member_type_is_ready_in(&state.stores, ty)
                                })
                            })
                        }) {
                            return Err(SourceMemberPublicationError::PendingContent(*aggregate));
                        }
                    }
                    let fields = draft
                        .definition()
                        .physical_field_records()
                        .map_err(|error| {
                            SourceMemberPublicationError::Input(
                                SemanticInputError::MemberProductUnavailable {
                                    aggregate: draft.id,
                                    error,
                                },
                            )
                        })?;
                    let member_inputs = fields
                        .map_or_else(Vec::new, |fields| {
                            fields.iter().map(|member| member.identity()).collect()
                        })
                        .into_iter()
                        .map(|member| {
                            crate::aggregates::AggregateFinalizationInputs::capture_member_type(
                                draft.definition(),
                                member,
                                &selected_aggregates,
                                &state.stores.aggregates,
                                &state.stores.types,
                                &state.stores.constants,
                            )
                            .map(|inputs| (member, Arc::new(inputs)))
                        })
                        .collect::<Result<BTreeMap<_, _>, _>>()
                        .map_err(SourceMemberPublicationError::Dependencies)?;
                    Ok((
                        PreparedSourceFacts::Members {
                            inputs: Arc::new(inputs),
                            member_inputs,
                        },
                        selected_aggregates,
                    ))
                },
            }
        })();
        let (inputs, selected_aggregates) = match validation {
            Ok(result) => result,
            Err(reason) => {
                drop(state);
                return Err(SourceMemberPublicationRefusal {
                    input: draft,
                    reason,
                });
            },
        };
        let mut inputs = match inputs {
            PreparedSourceFacts::Existing(publication) => {
                let id = draft.id;
                let definition = Arc::clone(&draft.base);
                drop(state);
                return Ok(PreparedSourceMemberPublication {
                    draft,
                    publication,
                    selected: Arc::new(selected.clone()),
                    definitions: vec![(id, definition)],
                });
            },
            inputs => inputs,
        };
        let owner = owner_id;
        // The full map authenticates the writer while selecting finalization
        // inputs. A checked writer also has private inputs (its own Shape
        // and default recipes). They are not independent reader selections.
        let reader_aggregates = if matches!(request, SourcePublicationRequest::ClosedMembers {
            shape: Some(_)
        }) {
            match selected_aggregate_records(&independent, &state.stores.aggregates) {
                Ok(records) => Some(records),
                Err(error) => {
                    return Err(SourceMemberPublicationRefusal {
                        input: draft,
                        reason: SourceMemberPublicationError::Input(error),
                    });
                },
            }
        } else {
            None
        };
        drop(state);
        // Full-content reads pin this exact source record; an equal allocation
        // would still invalidate that input.
        let namespace_definition = match request {
            SourcePublicationRequest::Members { namespace, .. }
                if namespace.definition().as_ref() == draft.definition() =>
            {
                Some(Arc::clone(namespace.definition()))
            },
            _ => None,
        };
        let selected_definition = selected_aggregates
            .get(&draft.id)
            .map(|selected| Arc::clone(selected.definition()));
        let mut definition = if draft.definition() == draft.base.as_ref() {
            Arc::clone(&draft.base)
        } else {
            match request {
                SourcePublicationRequest::Slot { .. } => {
                    Arc::clone(&slot_projection.expect("validated source slot projection").0)
                },
                _ => selected_definition
                    .as_ref()
                    .filter(|selected| selected.as_ref() == draft.definition())
                    .cloned()
                    .or(namespace_definition)
                    .unwrap_or_else(|| Arc::new(draft.definition().clone())),
            }
        };
        if matches!(
            request,
            SourcePublicationRequest::Members { .. }
                | SourcePublicationRequest::ClosedMembers { .. }
        ) && draft.is_concrete_member_writer()
        {
            let authority = std::mem::replace(
                &mut draft.member_authority,
                AggregateMemberAuthority::Concrete(ConcreteMemberAuthority::Transferring),
            );
            let ConcreteMemberAuthority::Building(mut builder) = (match authority {
                AggregateMemberAuthority::Concrete(authority) => authority,
                AggregateMemberAuthority::Source => unreachable!(),
            }) else {
                unreachable!("a returned source draft restores its original checked builder")
            };
            if let Err(reason) = builder.adopt_checked_source_members(draft.definition()) {
                draft.member_authority =
                    AggregateMemberAuthority::Concrete(ConcreteMemberAuthority::Building(builder));
                return Err(SourceMemberPublicationRefusal {
                    input: draft,
                    reason: SourceMemberPublicationError::Dependencies(reason),
                });
            }
            match self.prepare_instance_finalization(builder, selected) {
                Ok(prepared) => {
                    definition = Arc::clone(prepared.definition());
                    let PreparedSourceFacts::Members { inputs, .. } = &mut inputs else {
                        unreachable!("concrete finalization completes actual member Content")
                    };
                    *inputs = prepared.member_inputs();
                    draft.member_authority = AggregateMemberAuthority::Concrete(
                        ConcreteMemberAuthority::Prepared(prepared),
                    );
                },
                Err(refusal) => {
                    let reason = refusal.selected_authentication.as_ref().map_or(
                        SourceMemberPublicationError::Dependencies(refusal.reason),
                        |selected| SourceMemberPublicationError::Input(selected.error().clone()),
                    );
                    draft.member_authority = AggregateMemberAuthority::Concrete(
                        ConcreteMemberAuthority::Building(refusal.input),
                    );
                    return Err(SourceMemberPublicationRefusal {
                        input: draft,
                        reason,
                    });
                },
            }
        }
        let publication = match (request, inputs) {
            (
                SourcePublicationRequest::Slot { namespace, member },
                PreparedSourceFacts::Slot(inputs),
            ) => {
                let ty = definition
                    .field_member_by_identity(member)
                    .expect("validated source slot product")
                    .and_then(|member| member.ty())
                    .expect("ready source slot");
                SourceMemberPublication::Slot(PublishedSourceMember {
                    namespace: namespace.clone(),
                    proof: SourceMemberProof::Slot {
                        predecessor: Arc::clone(&draft.base),
                        stamp: Arc::default(),
                    },
                    definition: Arc::clone(&definition),
                    member,
                    ty,
                    inputs,
                })
            },
            (
                SourcePublicationRequest::Members {
                    namespace, slots, ..
                },
                PreparedSourceFacts::Members {
                    inputs,
                    member_inputs,
                },
            ) => {
                let predecessor = selected_definition
                    .as_ref()
                    .filter(|selected| same_source_identity(selected, &draft.base))
                    .cloned()
                    .unwrap_or_else(|| Arc::clone(&draft.base));
                let (succession, coverage) = content_coverage(
                    owner,
                    namespace,
                    &predecessor,
                    &draft.base,
                    slots,
                    &definition,
                    checked_shape.as_ref(),
                    &inputs,
                    &selected_aggregates,
                );
                let selected = Arc::new(selected.clone());
                SourceMemberPublication::Members(PublishedSourceMembers(Arc::new(
                    SourceMemberDefinition {
                        namespace: namespace.clone(),
                        root: Arc::clone(namespace.definition()),
                        succession,
                        coverage,
                        definition: Arc::clone(&definition),
                        commit_revision: PublicationStamp::default(),
                        inputs,
                        selected_aggregates: selected_aggregates.clone(),
                        selected,
                        checked_shape,
                        member_inputs,
                    },
                )))
            },
            (
                SourcePublicationRequest::ClosedMembers { .. },
                PreparedSourceFacts::Members {
                    inputs,
                    member_inputs,
                },
            ) => {
                let namespace = PublishedSourceNamespace {
                    owner,
                    publication: Arc::new(SourceNamespacePublication {
                        claim: draft.claim,
                        predecessor: Arc::clone(&draft.base),
                        definition: Arc::clone(&definition),
                        commit_revision: PublicationStamp::default(),
                    }),
                };
                let selected_aggregates = match reader_aggregates {
                    Some(mut records) => {
                        for id in inputs
                            .aggregates
                            .keys()
                            .chain(inputs.structural_content.keys())
                        {
                            if let Some(record) = selected_aggregates.get(id) {
                                records.insert(*id, record.clone());
                            }
                        }
                        records
                    },
                    None => selected_aggregates,
                };
                let (succession, coverage) = content_coverage(
                    owner,
                    &namespace,
                    &draft.base,
                    &draft.base,
                    &[],
                    &definition,
                    checked_shape.as_ref(),
                    &inputs,
                    &selected_aggregates,
                );
                let selected = Arc::new(independent.into_owned());
                SourceMemberPublication::ClosedMembers(PublishedSourceMembers(Arc::new(
                    SourceMemberDefinition {
                        namespace,
                        root: Arc::clone(&draft.base),
                        succession,
                        coverage,
                        definition: Arc::clone(&definition),
                        commit_revision: PublicationStamp::default(),
                        inputs,
                        selected_aggregates,
                        selected,
                        checked_shape,
                        member_inputs,
                    },
                )))
            },
            (SourcePublicationRequest::Namespace, PreparedSourceFacts::Namespace) => {
                SourceMemberPublication::Namespace(PublishedSourceNamespace {
                    owner,
                    publication: Arc::new(SourceNamespacePublication {
                        claim: draft.claim,
                        predecessor: Arc::clone(&draft.base),
                        definition: Arc::clone(&definition),
                        commit_revision: PublicationStamp::default(),
                    }),
                })
            },
            _ => unreachable!("source publication preparation kind"),
        };
        let id = draft.id;
        Ok(PreparedSourceMemberPublication {
            draft,
            publication,
            selected: Arc::new(selected.clone()),
            definitions: vec![(id, definition)],
        })
    }

    pub fn admit_source_members<'owner, 'prepared>(
        &'owner self,
        prepared: &'prepared mut PreparedSourceMemberPublication,
    ) -> Result<AdmittedSourceMemberPublication<'owner, 'prepared>, SourceMemberPublicationError>
    {
        self.admit_source_publication_with(prepared, SourcePublicationAcquisition::Try)
    }

    /// Admit a prepared publication after acquiring its store transaction.
    /// The caller must not retain another store lease across this operation.
    pub fn admit_source_publication<'owner, 'prepared>(
        &'owner self,
        prepared: &'prepared mut PreparedSourceMemberPublication,
    ) -> Result<AdmittedSourceMemberPublication<'owner, 'prepared>, SourceMemberPublicationError>
    {
        self.admit_source_publication_with(prepared, SourcePublicationAcquisition::Wait)
    }

    /// Acquire the actual source writer's retirement transaction for terminal
    /// failure or descriptive completion. Refusal leaves the writer intact.
    pub fn admit_source_retirement<'owner, 'draft>(
        &'owner self,
        draft: &'draft mut AggregateWriteDraft,
    ) -> Result<AdmittedSourceMemberRetirement<'owner, 'draft>, SourceMemberPublicationError> {
        if !self.same_owner(&draft.owner) {
            return Err(SourceMemberPublicationError::Storage(Box::new(
                AggregateWriteError::DifferentOwner,
            )));
        }
        let guard = self.source_publication_guard(SourcePublicationAcquisition::Wait)?;
        if !draft.active || guard.aggregate_claims.get(&draft.id) != Some(&Some(draft.claim)) {
            return Err(SourceMemberPublicationError::Storage(Box::new(
                AggregateWriteError::Busy(draft.id),
            )));
        }
        Ok(AdmittedSourceMemberRetirement {
            guard,
            input: SourceMemberRetirementInput::Writer(draft),
        })
    }

    /// Retire the actual reserved construction before member-writer birth. The
    /// held transaction composes with the canonical family's terminal wake.
    pub fn admit_reserved_source_retirement<'owner, 'reservation>(
        &'owner self,
        reservation: &'reservation crate::AggregateInstanceReservation,
    ) -> Result<AdmittedSourceMemberRetirement<'owner, 'reservation>, SourceMemberPublicationError>
    {
        let guard = self.source_publication_guard(SourcePublicationAcquisition::Wait)?;
        if reservation.receipt().owner_id() != self.owner_id()
            || guard
                .stores
                .aggregates
                .get(reservation.id())
                .is_none_or(|record| !Arc::ptr_eq(record, reservation.shell()))
            || guard
                .aggregate_claims
                .get(&reservation.id())
                .is_some_and(Option::is_some)
        {
            return Err(SourceMemberPublicationError::Storage(Box::new(
                AggregateWriteError::Busy(reservation.id()),
            )));
        }
        Ok(AdmittedSourceMemberRetirement {
            guard,
            input: SourceMemberRetirementInput::Reservation(reservation),
        })
    }

    fn admit_source_publication_with<'owner, 'prepared>(
        &'owner self,
        prepared: &'prepared mut PreparedSourceMemberPublication,
        acquisition: SourcePublicationAcquisition,
    ) -> Result<AdmittedSourceMemberPublication<'owner, 'prepared>, SourceMemberPublicationError>
    {
        if !self.same_owner(&prepared.draft.owner) {
            return Err(SourceMemberPublicationError::Storage(Box::new(
                AggregateWriteError::DifferentOwner,
            )));
        }
        let mut guard = self.source_publication_guard(acquisition)?;
        let definition = &prepared.definitions[0].1;
        let selected_aggregates =
            selected_aggregate_records(&prepared.selected, &guard.stores.aggregates)
                .map_err(SourceMemberPublicationError::Input)?;
        if !prepared.draft.is_concrete_member_writer()
            && !prepared.draft.base.is_unapplied_constructor()
        {
            super::publication::validate_completed_publication(&prepared.draft.base, definition)
                .map_err(|error| SourceMemberPublicationError::Storage(Box::new(error)))?;
        }
        validate_source_claim(&guard, &prepared.draft, definition)?;
        authenticate_selected_records(&guard, self.owner_id(), &prepared.selected)
            .map_err(SourceMemberPublicationError::Input)?;
        super::publication::validate_live_metadata(definition, &guard.stores)
            .map_err(SourceMemberPublicationError::Input)?;
        if let SourceMemberPublication::Members(publication)
        | SourceMemberPublication::ClosedMembers(publication) = &prepared.publication
        {
            if let Some(shape) = &publication.0.checked_shape {
                if matches!(&prepared.publication, SourceMemberPublication::Members(_)) {
                    authenticate_selected_records(&guard, self.owner_id(), &shape.read_receipt())
                        .map_err(SourceMemberPublicationError::Input)?;
                }
                if !shape.definition().same_member_shape(definition) {
                    return Err(SourceMemberPublicationError::Input(
                        SemanticInputError::ChangedAggregate(prepared.draft.id),
                    ));
                }
            }
            publication
                .0
                .inputs
                .authenticate_current_source_content(
                    &guard.stores.aggregates,
                    &guard.stores.types,
                    &guard.stores.constants,
                    &selected_aggregates,
                )
                .map_err(SourceMemberPublicationError::Dependencies)?;
        }
        if let SourceMemberPublication::Slot(member) = &prepared.publication {
            member
                .inputs
                .authenticate_with_selected_aggregates(
                    &guard.stores.aggregates,
                    &guard.stores.types,
                    &guard.stores.constants,
                    &selected_aggregates,
                )
                .map_err(SourceMemberPublicationError::Dependencies)?;
        }
        let finalization = match &prepared.draft.member_authority {
            AggregateMemberAuthority::Concrete(ConcreteMemberAuthority::Prepared(instance)) => {
                Some(
                    instance
                        .plan_in(&guard, self)
                        .map_err(SourceMemberPublicationError::from)?,
                )
            },
            _ => None,
        };
        if let Some(commit) = &finalization {
            guard.stores.aggregates.reserve_finalization_slot(commit);
        }
        Ok(AdmittedSourceMemberPublication {
            guard,
            prepared,
            revision: jai_base::next_revision(),
            finalization,
        })
    }
}

fn validate_source_draft(
    state: &StoreState,
    owner: SemanticStoreOwnerId,
    draft: &AggregateWriteDraft,
    selected: &SemanticInputReceipt,
) -> Result<(), SourceMemberPublicationError> {
    validate_source_claim(state, draft, draft.definition())?;
    authenticate_selected_records(state, owner, selected)
        .map_err(SourceMemberPublicationError::Input)
}

#[track_caller]
fn validate_source_claim(
    state: &StoreState,
    draft: &AggregateWriteDraft,
    definition: &AggregateDef,
) -> Result<(), SourceMemberPublicationError> {
    if draft.is_concrete_member_writer() {
        let finalization = matches!(&draft.member_authority,
            AggregateMemberAuthority::Concrete(ConcreteMemberAuthority::Prepared(instance))
                if std::ptr::eq(instance.definition().as_ref(), definition));
        if definition.instance_context() != draft.base.instance_context()
            || (!finalization
                && (definition.instance_state() != draft.base.instance_state()
                    || !matches!(
                        definition.instance_state(),
                        Some(crate::AggregateInstanceState::Constructing(_))
                    )))
        {
            return Err(SourceMemberPublicationError::NotSourceAggregate);
        }
    } else if !draft.base.is_unapplied_constructor() {
        super::publication::validate_completed_edit(&draft.base, definition)
            .map_err(|error| SourceMemberPublicationError::Storage(Box::new(error)))?;
    } else if !definition.is_unapplied_constructor()
        || definition.instance_context() != draft.base.instance_context()
        || definition.parameters != draft.base.parameters
        || definition.source_complete
    {
        return Err(SourceMemberPublicationError::NotSourceAggregate);
    }
    if state.aggregate_claims.get(&draft.id) != Some(&Some(draft.claim)) {
        return Err(SourceMemberPublicationError::Storage(Box::new(
            AggregateWriteError::Busy(draft.id),
        )));
    }
    if state
        .stores
        .aggregates
        .get(draft.id)
        .is_none_or(|current| !Arc::ptr_eq(current, &draft.base))
    {
        return Err(SourceMemberPublicationError::Storage(Box::new(
            AggregateWriteError::Changed(draft.id),
        )));
    }
    if definition.id != draft.id
        || definition.key != draft.base.key
        || definition.source != draft.base.source
        || definition.source_body_fingerprint != draft.base.source_body_fingerprint
    {
        return Err(SourceMemberPublicationError::NamespaceChanged(draft.id));
    }
    if definition.source.is_none()
        || (definition.instance_state().is_some()
            && !definition.is_unapplied_constructor()
            && !draft.is_concrete_member_writer())
        || (!definition.parameters.is_empty() && !definition.is_unapplied_constructor())
        || !matches!(
            definition.key.kind,
            crate::AggregateKind::Struct
                | crate::AggregateKind::Union
                | crate::AggregateKind::Enum
                | crate::AggregateKind::EnumFlags
        )
        || definition.physical_field_records().is_err()
    {
        return Err(SourceMemberPublicationError::NotSourceAggregate);
    }
    Ok(())
}

pub struct SourceMemberPublicationRefusal {
    pub input: Box<AggregateWriteDraft>,
    pub reason: SourceMemberPublicationError,
}

/// A reserved nominal whose elected member writer could not yet be admitted.
pub struct SourceMemberConstructionRefusal {
    pub reservation: Box<crate::AggregateInstanceReservation>,
    pub reason: SourceMemberPublicationError,
}

pub struct PreparedSourceMemberPublication {
    draft: Box<AggregateWriteDraft>,
    publication: SourceMemberPublication,
    selected: Arc<SemanticInputReceipt>,
    definitions: Vec<(AggregateId, Arc<AggregateDef>)>,
}

impl PreparedSourceMemberPublication {
    pub fn publication(&self) -> &SourceMemberPublication {
        &self.publication
    }

    pub fn prerequisite_inputs(&self) -> &SemanticInputReceipt {
        &self.selected
    }

    pub fn aggregate_id(&self) -> AggregateId {
        self.draft.id
    }

    /// Exact completed source bodies selected by this candidate's physical inputs.
    /// Nominal-only references and the candidate's own predecessor are not edges.
    pub fn completed_body_dependencies(
        &self,
    ) -> impl Iterator<Item = (TypeId, &Arc<AggregateDef>)> {
        let content = match &self.publication {
            SourceMemberPublication::Members(content)
            | SourceMemberPublication::ClosedMembers(content) => Some(content),
            _ => None,
        };
        content.into_iter().flat_map(|content| {
            content
                .0
                .inputs
                .types
                .iter()
                .chain(content.0.selected.types.iter().map(|(id, ty)| (id, ty)))
                .filter_map(move |(ty, record)| {
                    let Type::Aggregate { definition, .. } = record.as_ref() else {
                        return None;
                    };
                    if *definition == content.aggregate_id() {
                        return None;
                    }
                    let physical = match content.0.selected_aggregates.get(definition) {
                        Some(crate::aggregates::SelectedAggregateRecord::Content(input)) => {
                            Some(input.definition())
                        },
                        _ => match content
                            .0
                            .selected
                            .source_members
                            .get(&SourceReadKey::Content(*definition))
                        {
                            Some(SourceRead::Content(input)) => Some(input.definition()),
                            _ => content
                                .0
                                .inputs
                                .aggregates
                                .get(definition)
                                .filter(|input| input.source_complete),
                        },
                    }?;
                    Some((*ty, physical))
                })
        })
    }

    /// The immutable aggregate record that this source publication will install.
    ///
    /// Consumers may prepare derived products against this exact candidate
    /// before the publication wake makes it visible.
    pub fn aggregate_record(&self) -> Option<&Arc<AggregateDef>> {
        self.definitions
            .iter()
            .find(|(aggregate, _)| *aggregate == self.draft.id)
            .map(|(_, definition)| definition)
    }

    /// Issue immutable shape reads from this authenticated source publication.
    /// This does not publish members or certify completion of their defaults.
    pub fn selected_member_shape(
        &self,
        ty: TypeId,
    ) -> Result<super::SelectedMemberShape, SemanticInputError> {
        let definition = self
            .aggregate_record()
            .ok_or(SemanticInputError::MissingAggregate(self.aggregate_id()))?;
        super::SelectedMemberShape::from_source_publication(
            &self.draft.owner,
            ty,
            Arc::clone(definition),
            &self.selected,
        )
    }

    /// Project only the names from this exact prepared Namespace publication.
    pub fn selected_member_namespace(
        &self,
        ty: TypeId,
    ) -> Result<super::SelectedMemberNamespace, SemanticInputError> {
        let SourceMemberPublication::Namespace(namespace) = &self.publication else {
            return Err(SemanticInputError::ChangedAggregateIdentity(
                self.aggregate_id(),
            ));
        };
        self.draft
            .select_member_namespace_record(ty, &self.selected, Arc::clone(namespace.definition()))
            .map(|selected| selected.with_publication(namespace.clone()))
    }

    pub fn closes_namespace(&self) -> bool {
        matches!(
            self.publication,
            SourceMemberPublication::Namespace(_) | SourceMemberPublication::ClosedMembers(_)
        )
    }

    pub fn member_slot(&self) -> Option<AggregateMemberId> {
        match &self.publication {
            SourceMemberPublication::Slot(member) => Some(member.member),
            _ => None,
        }
    }

    pub fn completes_namespace(&self, namespace: &PublishedSourceNamespace) -> bool {
        match &self.publication {
            SourceMemberPublication::Members(product) => {
                product.namespace().same_publication(namespace)
            },
            SourceMemberPublication::Slot(member) => member.namespace.same_publication(namespace),
            _ => false,
        }
    }

    pub fn into_draft(self) -> Box<AggregateWriteDraft> {
        let Self { mut draft, .. } = self;
        if let AggregateMemberAuthority::Concrete(authority) = std::mem::replace(
            &mut draft.member_authority,
            AggregateMemberAuthority::Source,
        ) {
            draft.member_authority = AggregateMemberAuthority::Concrete(match authority {
                ConcreteMemberAuthority::Prepared(prepared) => {
                    ConcreteMemberAuthority::Building(prepared.into_builder())
                },
                ConcreteMemberAuthority::Building(builder) => {
                    ConcreteMemberAuthority::Building(builder)
                },
                ConcreteMemberAuthority::Transferring => unreachable!(
                    "a source publication never exposes a synchronous construction transfer"
                ),
            });
        }
        draft
    }
}

pub struct AdmittedSourceMemberPublication<'owner, 'prepared> {
    guard: StoreStateGuard<'owner>,
    prepared: &'prepared mut PreparedSourceMemberPublication,
    revision: u64,
    finalization: Option<crate::AggregateFinalizationCommit>,
}

pub struct AppliedSourceMemberPublication<'owner> {
    guard: StoreStateGuard<'owner>,
    publication: SourceMemberPublication,
    retired: Vec<(AggregateId, Arc<AggregateDef>)>,
    instance: Option<crate::AggregateFinalizationReceipt>,
}

/// An authenticated source claim held for one atomic terminal transition.
pub struct AdmittedSourceMemberRetirement<'owner, 'draft> {
    guard: StoreStateGuard<'owner>,
    input: SourceMemberRetirementInput<'draft>,
}

enum SourceMemberRetirementInput<'input> {
    Writer(&'input mut AggregateWriteDraft),
    Reservation(&'input crate::AggregateInstanceReservation),
}

/// A released writer whose store lock stays held until wake publication ends.
pub struct AppliedSourceMemberRetirement<'owner> {
    guard: StoreStateGuard<'owner>,
}

impl<'owner> AdmittedSourceMemberRetirement<'owner, '_> {
    /// Whether this transaction owns the aggregate in the selected store.
    pub fn owns_aggregate(&self, owner: SemanticStoreOwnerId, aggregate: AggregateId) -> bool {
        match &self.input {
            SourceMemberRetirementInput::Writer(draft) => {
                draft.owner.owner_id() == owner && draft.id == aggregate
            },
            SourceMemberRetirementInput::Reservation(reservation) => {
                reservation.receipt().owner_id() == owner && reservation.id() == aggregate
            },
        }
    }

    /// Whether the candidate was issued by this same elected source writer.
    pub fn authenticates(&self, candidate: &super::SelectedMemberNamespace) -> bool {
        matches!(&self.input, SourceMemberRetirementInput::Writer(draft)
            if candidate.belongs_to_writer(draft))
    }

    /// Authenticate successful descriptive completion against this exact live
    /// constructor writer and its already-published immutable Shape.
    pub fn authenticates_descriptive(
        &self,
        candidate: &super::SelectedMemberNamespace,
        shape: &super::SelectedMemberShape,
    ) -> bool {
        let SourceMemberRetirementInput::Writer(draft) = &self.input else {
            return false;
        };
        candidate.belongs_to_writer(draft)
            && shape.uses_namespace(candidate)
            && shape.definition().is_unapplied_constructor()
            && draft.definition().is_unapplied_constructor()
            && !draft.definition().source_complete
            && shape.definition().same_member_shape(draft.definition())
            && self
                .guard
                .stores
                .aggregates
                .get(draft.id)
                .is_some_and(|current| Arc::ptr_eq(current, &draft.base))
    }

    /// Release the actual elected claim while retaining the owner transaction.
    pub fn apply(mut self) -> AppliedSourceMemberRetirement<'owner> {
        match self.input {
            SourceMemberRetirementInput::Writer(draft) => {
                if draft.is_concrete_member_writer() {
                    self.guard.stores.aggregates.abort_instance(draft.id);
                    self.guard.revision = jai_base::next_revision();
                }
                *self
                    .guard
                    .aggregate_claims
                    .get_mut(&draft.id)
                    .expect("admitted source claim remains present") = None;
                draft.active = false;
            },
            SourceMemberRetirementInput::Reservation(reservation) => {
                self.guard
                    .stores
                    .aggregates
                    .abort_instance(reservation.id());
                self.guard.revision = jai_base::next_revision();
            },
        }
        AppliedSourceMemberRetirement { guard: self.guard }
    }
}

impl AppliedSourceMemberRetirement<'_> {
    /// Release the store transaction after the family wake commits.
    pub fn release(self) {
        drop(self.guard);
    }
}

impl<'owner> AdmittedSourceMemberPublication<'owner, '_> {
    /// Authenticate completed content against the elected writer, candidate
    /// namespace, and the exact shape whose types its consumers observed.
    pub fn authenticates_content(
        &self,
        namespace: &super::SelectedMemberNamespace,
        shape: &super::SelectedMemberShape,
    ) -> bool {
        let SourceMemberPublication::ClosedMembers(content) = &self.prepared.publication else {
            return false;
        };
        namespace.belongs_to_writer(&self.prepared.draft)
            && shape.uses_namespace(namespace)
            && content
                .0
                .checked_shape
                .as_ref()
                .is_some_and(|original| original.same_issuance(shape))
            && self.prepared.aggregate_record().is_some_and(|definition| {
                definition.source_complete && shape.definition().same_member_shape(definition)
            })
    }

    pub fn apply(mut self) -> AppliedSourceMemberPublication<'owner> {
        let id = self.prepared.draft.id;
        let instance = if let Some(commit) = self.finalization {
            Some(
                self.guard
                    .stores
                    .aggregates
                    .apply_instance_finalization(commit),
            )
        } else {
            self.guard.stores.aggregates.install_reserved_definitions(
                &mut self.prepared.definitions,
                &[],
                self.revision,
            );
            None
        };
        if !self.prepared.publication.is_committed() {
            self.prepared.publication.mark_committed(self.revision);
            self.guard.source_publications.entry(id).or_default().push(
                super::member_shapes::SourcePublicationTransition::Checked(
                    self.prepared.publication.clone(),
                ),
            );
            if let SourceMemberPublication::Members(content)
            | SourceMemberPublication::ClosedMembers(content) = &self.prepared.publication
            {
                self.guard
                    .stores
                    .aggregates
                    .install_source_content(content.clone());
            }
        }
        if let SourceMemberPublication::Namespace(namespace) = &self.prepared.publication
            && namespace.publication.claim == self.prepared.draft.claim
        {
            self.prepared.draft.issued_namespace = Some(namespace.clone());
        }
        if matches!(
            self.prepared.publication,
            SourceMemberPublication::Namespace(_) | SourceMemberPublication::Slot(_),
        ) {
            self.prepared.draft.base = Arc::clone(
                self.guard
                    .stores
                    .aggregates
                    .get(id)
                    .expect("installed source publication"),
            );
            if let AggregateMemberAuthority::Concrete(ConcreteMemberAuthority::Building(builder)) =
                &mut self.prepared.draft.member_authority
            {
                builder.continue_member_shell(Arc::clone(&self.prepared.draft.base));
            }
        } else {
            *self
                .guard
                .aggregate_claims
                .get_mut(&id)
                .expect("admitted source aggregate claim") = None;
            self.prepared.draft.active = false;
        }
        self.guard.revision = self.revision;
        AppliedSourceMemberPublication {
            guard: self.guard,
            publication: self.prepared.publication.clone(),
            retired: std::mem::take(&mut self.prepared.definitions),
            instance,
        }
    }
}

impl AppliedSourceMemberPublication<'_> {
    pub fn publication(&self) -> SourceMemberPublication {
        self.publication.clone()
    }

    pub fn release(self) {
        let Self {
            guard,
            retired,
            publication: _,
            instance,
        } = self;
        drop(guard);
        drop(retired);
        drop(instance);
    }
}

impl Clone for SemanticRecords<'_> {
    fn clone(&self) -> Self {
        let backing = match &self.backing {
            SemanticRecordsBacking::Live(owner) => SemanticRecordsBacking::Live(owner),
            SemanticRecordsBacking::Stores(stores) => SemanticRecordsBacking::Stores(stores),
            SemanticRecordsBacking::Image(image) => SemanticRecordsBacking::Image(image),
            SemanticRecordsBacking::ConstructionImage {
                source,
                helper_types,
                helper_constants,
                nominal_shells,
                member_facets,
            } => SemanticRecordsBacking::ConstructionImage {
                source: Arc::clone(source),
                helper_types: Arc::clone(helper_types),
                helper_constants: Arc::clone(helper_constants),
                nominal_shells: Arc::clone(nominal_shells),
                member_facets: Arc::clone(member_facets),
            },
        };
        Self {
            explicit_member_aggregate: self.explicit_member_aggregate.clone(),
            backing,
            types: Arc::clone(&self.types),
            constants: Arc::clone(&self.constants),
            aggregates: Arc::clone(&self.aggregates),
            nominal_aggregates: Arc::clone(&self.nominal_aggregates),
            observation: self.observation.clone(),
            owner: self.owner,
        }
    }
}

use std::collections::BTreeSet;

use super::*;
use crate::ConstantReference;

impl SemanticStoreOwner {
    /// Issue the exact value pins for these roots, including reachable nominal
    /// identities, without creating an independent accumulating read scope.
    pub fn selected_values(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.close_selected_values(types, constants)
            .map(|closed| closed.0)
    }

    /// Close immutable value roots once, for a consumer that needs the
    /// resulting value manifest as well as an admission receipt.
    pub fn close_selected_values(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<ClosedSemanticValues, SemanticInputError> {
        let values = SemanticInputReceipt::from_value_roots(
            self.owner_id(),
            None,
            types,
            constants,
            |id| self.current_type(id),
            |id| self.current_constant(id),
        )?;
        values
            .with_value_nominals(|id| {
                self.read()
                    .aggregates
                    .get(id)
                    .map(|record| (record.key.clone(), record.source))
            })
            .map(ClosedSemanticValues)
    }
}

impl SemanticRecords<'_> {
    /// Retain exactly the reachable immutable value records in this input.
    /// Aggregate content and metadata capabilities require their own admission.
    pub fn selected_values(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        // A value closure is one operation over the admitted backing. Its
        // visited set already selects each ID once; there is no separate
        // accumulating reader whose pins need to be recorded or copied out.
        SemanticInputReceipt::from_value_roots(
            self.owner,
            self.receipt_image_revision(),
            types,
            constants,
            |id| {
                let record = self.available_type_record(id)?;
                self.observe_type(id, &record);
                Some(record)
            },
            |id| {
                let record = self.available_constant_record(id)?;
                self.observe_constant(id, &record);
                Some(record)
            },
        )?
        .with_value_nominals(|id| {
            let record = self.nominal_aggregate_record(id)?;
            Some(self.observe_nominal(id, (record.key.clone(), record.source)))
        })
    }
}

impl SemanticInputReceipt {
    pub(super) fn with_value_nominals(
        mut self,
        identity: impl Fn(
            AggregateId,
        ) -> Option<(crate::AggregateKey, Option<crate::AggregateSourceId>)>,
    ) -> Result<Self, SemanticInputError> {
        let nominals: BTreeSet<_> = self
            .types
            .iter()
            .filter_map(|(_, ty)| match ty.as_ref() {
                Type::Aggregate { definition, .. } => Some(*definition),
                _ => None,
            })
            .collect();
        self.nominal_aggregates = nominals
            .into_iter()
            .map(|id| {
                let (key, source) = identity(id).ok_or(SemanticInputError::MissingAggregate(id))?;
                Ok((id, key, source))
            })
            .collect::<Result<_, _>>()?;
        Ok(self)
    }

    pub(super) fn from_value_roots(
        owner: SemanticStoreOwnerId,
        image_revision: Option<u64>,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        type_record: impl Fn(TypeId) -> Option<Arc<Type>>,
        constant_record: impl Fn(ConstId) -> Option<Arc<ConstantValue>>,
    ) -> Result<Self, SemanticInputError> {
        jai_telemetry::count(jai_telemetry::Work::StoreValueClosures, 1);
        let mut selected_types = Vec::new();
        let mut selected_constants = Vec::new();
        collect_selected_value_records(
            types,
            constants,
            |id| {
                let record = type_record(id)?;
                selected_types.push((id, Arc::clone(&record)));
                Some(record)
            },
            |id| {
                let record = constant_record(id)?;
                selected_constants.push((id, Arc::clone(&record)));
                Some(record)
            },
        )?;
        selected_types.sort_unstable_by_key(|(id, _)| *id);
        selected_constants.sort_unstable_by_key(|(id, _)| *id);
        Ok(SemanticInputReceipt {
            owner,
            image_revision,
            types: selected_types,
            constants: selected_constants,
            aggregates: Vec::new(),
            source_members: SourceReads::default(),
            nominal_aggregates: Vec::new(),
        })
    }

    /// Re-select this value-only receipt from another read of the same semantic
    /// records. Metadata and aggregate membership receipts require their owning
    /// transition and cannot be rebound as value pins.
    pub fn reselect_values(
        &self,
        records: &SemanticRecords<'_>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        if self.owner != records.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !self.aggregates.is_empty()
            || !self.source_members.is_empty()
            || !self.nominal_aggregates.is_empty()
        {
            return Err(SemanticInputError::DifferentImage);
        }
        let selected = records.selected_values(
            self.types.iter().map(|(id, _)| *id),
            self.constants.iter().map(|(id, _)| *id),
        )?;
        for (id, expected) in &self.types {
            let actual = selected
                .types
                .binary_search_by_key(id, |(candidate, _)| *candidate)
                .ok()
                .map(|index| &selected.types[index].1)
                .ok_or(SemanticInputError::MissingType(*id))?;
            if !Arc::ptr_eq(actual, expected) {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &self.constants {
            let actual = selected
                .constants
                .binary_search_by_key(id, |(candidate, _)| *candidate)
                .ok()
                .map(|index| &selected.constants[index].1)
                .ok_or(SemanticInputError::MissingConstant(*id))?;
            if !Arc::ptr_eq(actual, expected) {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        Ok(selected)
    }
}

pub(super) fn collect_selected_value_records<
    T: std::borrow::Borrow<Type>,
    C: std::borrow::Borrow<ConstantValue>,
>(
    types: impl IntoIterator<Item = TypeId>,
    constants: impl IntoIterator<Item = ConstId>,
    mut type_record: impl FnMut(TypeId) -> Option<T>,
    mut constant_record: impl FnMut(ConstId) -> Option<C>,
) -> Result<(), SemanticInputError> {
    walk_value_record_closure(
        types
            .into_iter()
            .map(ConstantReference::Type)
            .chain(constants.into_iter().map(ConstantReference::Constant)),
        |id| {
            type_record(id)
                .map(Some)
                .ok_or(SemanticInputError::MissingType(id))
        },
        |id| {
            constant_record(id)
                .map(Some)
                .ok_or(SemanticInputError::MissingConstant(id))
        },
    )
}

#[derive(Default)]
struct WalkedTypes {
    // Keep common interner slots inline. Sparse and detached IDs do not size
    // this bitmap and still compare by their full identity in the fallback.
    low: [u64; 32],
    sparse: BTreeSet<TypeId>,
}

impl WalkedTypes {
    fn insert(&mut self, id: TypeId) -> bool {
        let bits = u64::BITS;
        let Some(word) = self.low.get_mut((id.0 / bits) as usize) else {
            return self.sparse.insert(id);
        };
        let bit = 1 << (id.0 % bits);
        let first = *word & bit == 0;
        *word |= bit;
        first
    }
}

/// Walk only immutable value edges. A caller can stop at an unavailable
/// record when checking an invariant independent of readiness.
pub(super) fn walk_value_record_closure<
    T: std::borrow::Borrow<Type>,
    C: std::borrow::Borrow<ConstantValue>,
>(
    roots: impl IntoIterator<Item = ConstantReference>,
    mut type_record: impl FnMut(TypeId) -> Result<Option<T>, SemanticInputError>,
    mut constant_record: impl FnMut(ConstId) -> Result<Option<C>, SemanticInputError>,
) -> Result<(), SemanticInputError> {
    let mut pending = roots.into_iter().collect::<Vec<_>>();
    let mut seen_types = WalkedTypes::default();
    let mut seen_constants = BTreeSet::new();
    while let Some(record) = pending.pop() {
        match record {
            ConstantReference::Type(id) if seen_types.insert(id) => {
                if let Some(record) = type_record(id)? {
                    record
                        .borrow()
                        .visit_semantic_references(|reference| pending.push(reference));
                }
            },
            ConstantReference::Constant(id) if seen_constants.insert(id) => {
                if let Some(record) = constant_record(id)? {
                    record
                        .borrow()
                        .visit_semantic_references(|reference| pending.push(reference));
                }
            },
            ConstantReference::Type(_) | ConstantReference::Constant(_) => {},
        }
    }
    Ok(())
}

/// Validate immutable type identity edges without traversing aggregate bodies.
pub fn validate_nominal_value_records(
    root: TypeId,
    types: &TypeInterner,
    constants: &ConstantInterner,
    has_aggregate: impl Fn(AggregateId) -> bool,
) -> Result<(), SemanticInputError> {
    let mut missing_aggregate = None;
    let result = collect_selected_value_records(
        [root],
        [],
        |id| {
            let record = types.get(id)?;
            if let Type::Aggregate { definition, .. } = record
                && !has_aggregate(*definition)
            {
                missing_aggregate = Some(*definition);
                return None;
            }
            Some(record)
        },
        |id| constants.get(id),
    );
    missing_aggregate.map_or(result, |id| Err(SemanticInputError::MissingAggregate(id)))
}

pub struct PreparedSemanticValueAdmission<'a> {
    current: StoreStateGuard<'a>,
    types: MutexGuard<'a, HelperTypes>,
    constants: MutexGuard<'a, HelperConstants>,
    source: Arc<SemanticStoresImage>,
    nominal_shells: Arc<Mutex<NominalShells>>,
    member_facets: MutexGuard<'a, MemberFacets>,
    prepared_facets: MemberFacets,
    receipt: SemanticInputReceipt,
    observed_prefix: SourceReads,
    projected_frame: Option<Box<ScopedFrameProjection>>,
}

struct ScopedFrameProjection {
    original: SemanticInputReceipt,
    projected: SemanticInputReceipt,
}

impl PreparedSemanticValueAdmission<'_> {
    pub fn receipt(&self) -> &SemanticInputReceipt {
        &self.receipt
    }

    /// Accumulate the prepared records into the exact receiving prefix.
    /// For a scoped composition, its authenticated lexical predecessor is
    /// writer provenance, not another selected physical Shape. A refusal
    /// does not change `retained` or commit admission.
    pub fn merge_scoped_receipt(
        &self,
        retained: &mut SemanticInputReceipt,
    ) -> Result<(), SemanticInputError> {
        let Some(frame) = &self.projected_frame else {
            return retained.merge_selected(self.receipt());
        };
        if !retained.same_inputs(&frame.original) {
            return Err(SemanticInputError::DifferentImage);
        }
        let mut projected = frame.projected.clone();
        projected.merge_selected(self.receipt())?;
        *retained = projected;
        Ok(())
    }

    /// The complete accepted child read proof, including direct observations
    /// authenticated against the existing prefix rather than transferred again.
    /// Use this for read attribution; `receipt` remains the transfer delta.
    pub fn observed_receipt(&self) -> Result<SemanticInputReceipt, SemanticInputError> {
        observed_receipt(&self.receipt, &self.observed_prefix)
    }

    /// Transfer a producer's separately sealed read proof, not the prefix it
    /// carried for validation. Every retained observation must be covered by
    /// the same accepted inputs after normalization into the receiving image.
    pub fn observed_subset(
        &self,
        proof: &SemanticInputReceipt,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        let accepted = self.observed_receipt()?;
        let mut proof = proof.clone();
        proof.image_revision = Some(self.source.revision());
        proof
            .source_members
            .refresh_for_image(&self.source, &self.prepared_facets)?;
        let mut covered = accepted.clone();
        covered.merge_selected(&proof)?;
        if !covered.same_inputs(&accepted) {
            return Err(SemanticInputError::DifferentImage);
        }
        Ok(proof)
    }

    /// Prepare the immutable construction image that admission will publish.
    ///
    /// Selected helper values are included in the image without committing them
    /// to the live construction first, so a later publication refusal leaves the
    /// original selected input unchanged.
    pub fn freeze_selected(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticConstructionImage, SemanticInputError> {
        self.freeze_with_authenticated_baseline(selected, None)
    }

    pub(super) fn freeze_with_authenticated_baseline(
        &self,
        selected: &SemanticInputReceipt,
        baseline: Option<&SemanticInputReceipt>,
    ) -> Result<SemanticConstructionImage, SemanticInputError> {
        FreezeReadView {
            source: &self.source,
            current: &self.current,
            types: &self.types,
            constants: &self.constants,
            member_facets: &self.prepared_facets,
            admitted: &self.receipt,
        }
        .freeze(selected, baseline, || {
            Ok(super::source_members::try_borrow_records(&self.nominal_shells)?.clone())
        })
    }

    pub fn commit(mut self) -> SemanticInputReceipt {
        let mut shells = self
            .nominal_shells
            .lock()
            .expect("construction nominal facets were poisoned");
        for (id, ..) in &self.receipt.nominal_aggregates {
            if self.source.aggregates().get(*id).is_none() {
                let record = self
                    .current
                    .stores
                    .aggregates
                    .get(*id)
                    .expect("prepared nominal input retains its aggregate");
                shells.insert_missing(*id, record);
            }
        }
        drop(shells);
        self.types
            .extend_changed(self.receipt.types.iter().cloned());
        self.constants
            .extend_changed(self.receipt.constants.iter().cloned());
        *self.member_facets = self.prepared_facets;
        drop(self.current);
        self.receipt
    }
}

/// The immutable data and admitted selections needed to seal a private image.
struct FreezeReadView<'a> {
    source: &'a Arc<SemanticStoresImage>,
    current: &'a StoreState,
    types: &'a HelperTypes,
    constants: &'a HelperConstants,
    member_facets: &'a MemberFacets,
    admitted: &'a SemanticInputReceipt,
}

impl FreezeReadView<'_> {
    fn freeze(
        self,
        selected: &SemanticInputReceipt,
        baseline: Option<&SemanticInputReceipt>,
        get_shells: impl FnOnce() -> Result<NominalShells, SemanticInputError>,
    ) -> Result<SemanticConstructionImage, SemanticInputError> {
        let Self {
            source,
            current,
            types,
            constants,
            member_facets,
            admitted,
        } = self;
        if selected.owner != source.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        if selected.image_revision != Some(source.revision()) {
            return Err(SemanticInputError::DifferentImage);
        }
        for (id, expected) in &admitted.types {
            let index = selected
                .types
                .binary_search_by_key(id, |(candidate, _)| *candidate)
                .map_err(|_| SemanticInputError::ChangedType(*id))?;
            if !Arc::ptr_eq(&selected.types[index].1, expected) {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &admitted.constants {
            let index = selected
                .constants
                .binary_search_by_key(id, |(candidate, _)| *candidate)
                .map_err(|_| SemanticInputError::ChangedConstant(*id))?;
            if !Arc::ptr_eq(&selected.constants[index].1, expected) {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        let mut selected = selected.clone();
        selected.merge_selected(admitted)?;
        validate_value_records(
            source,
            &current.stores,
            types,
            constants,
            selected.types.iter().map(|(id, record)| (*id, record)),
            selected.constants.iter().map(|(id, record)| (*id, record)),
        )?;
        let mut helper_types = types.clone();
        helper_types.extend_changed(selected.types.iter().cloned());
        let mut helper_constants = constants.clone();
        helper_constants.extend_changed(selected.constants.iter().cloned());
        let mut nominal_shells = get_shells()?;
        let member_facets = member_facets.clone();
        let mut aggregate_pins = selected
            .aggregates
            .iter()
            .cloned()
            .collect::<AggregateReadPins>();
        aggregate_pins.source = selected.source_members.clone();
        for read in aggregate_pins.source.values() {
            read.authenticate_image(source, &member_facets)?;
        }
        let recovery_exclusions = std::cell::OnceCell::new();
        for (id, key, origin) in &selected.nominal_aggregates {
            let record = source
                .aggregates()
                .get(*id)
                .cloned()
                .or_else(|| source.reflection_nominals.get(id).cloned())
                .or_else(|| current.stores.aggregates.get(*id).cloned())
                .or_else(|| nominal_shells.get(id).cloned())
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if &record.key != key || record.source != *origin {
                // Only the fork of an authenticated image can carry an
                // exact baseline-only shell past its own retired live record.
                if let Some(prefix) = baseline
                    && record.key == *key
                    && record.source.is_none()
                    && matches!(
                        record.instance_state(),
                        Some(crate::AggregateInstanceState::Failed(_))
                    )
                    && source.aggregates().get(*id).is_none()
                    && !source.reflection_nominals.contains_key(id)
                    && nominal_shells
                        .get(id)
                        .is_some_and(|shell| &shell.key == key && shell.source == *origin)
                    && prefix
                        .nominal_aggregates
                        .binary_search_by_key(id, |pin| pin.0)
                        .is_ok_and(|n| {
                            let pin = &prefix.nominal_aggregates[n];
                            &pin.1 == key && pin.2 == *origin
                        })
                    && !recovery_exclusions
                        .get_or_init(|| {
                            prefix
                                .aggregates
                                .iter()
                                .chain(&admitted.aggregates)
                                .map(|(id, _)| *id)
                                .chain(
                                    prefix
                                        .source_members
                                        .values()
                                        .chain(admitted.source_members.values())
                                        .map(|read| read.aggregate_id()),
                                )
                                .chain(admitted.nominal_aggregates.iter().map(|pin| pin.0))
                                .chain(admitted.types.iter().filter_map(
                                    |(_, ty)| match ty.as_ref() {
                                        Type::Aggregate { definition, .. } => Some(*definition),
                                        _ => None,
                                    },
                                ))
                                .collect::<BTreeSet<_>>()
                        })
                        .contains(id)
                {
                    continue;
                }
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
            nominal_shells.insert_missing(*id, &record);
        }
        Ok(SemanticConstructionImage {
            owner: source.owner_id(),
            source: Arc::clone(source),

            helper_types,
            helper_constants,
            nominal_shells,
            member_facets: Arc::new(member_facets),
            aggregate_pins,
        })
    }
}

/// Which provenance an authenticated receiving prefix can preserve.
#[derive(Clone, Copy)]
enum RetainedProvenance {
    ExactOnly,
    // The transfer boundary already projects the marked initializer receipts.
    // An independent Shape must not borrow their predecessor authority.
    InitializerTransfer,
    Frozen,
    Scoped,
    ScopedFreeze,
}

impl SemanticConstruction<'_> {
    /// Admit a producer's selected values without replacing this input's source.
    pub fn admit_selected_values(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.prepare_selected_values(selected)
            .map(PreparedSemanticValueAdmission::commit)
    }

    pub fn prepare_selected_values(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.prepare_selected_receipts(std::iter::once(selected))
    }

    /// Admit exact same-owner producer receipts against this construction's
    /// source, preserving their selected aggregate revisions as well as values.
    pub fn prepare_selected_receipts<'selected>(
        &self,
        selections: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.prepare_receipts_against(
            &self.aggregates,
            None,
            selections,
            None,
            RetainedProvenance::ExactOnly,
        )
    }

    /// Prepare an original initializer transfer without reselecting a lexical
    /// read proved by the receiver's exact Content or completed composition.
    /// Preserve the physical proof in the result. The caller retains the
    /// original producer receipts and lexical record scope; ordinary inputs
    /// are not projected.
    pub fn prepare_initializer_transfer<'selected>(
        &self,
        records: &SemanticRecords<'_>,
        selections: impl IntoIterator<Item = (&'selected SemanticInputReceipt, bool)>,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.prepare_initializer_transfer_against(
            records,
            &records.input_receipt(),
            selections,
            RetainedProvenance::InitializerTransfer,
        )
    }

    /// Project the authenticated checked inputs of one original initializer
    /// into its checking scope. Only the exact writer can transfer a closed
    /// Shape; the remaining inputs use normal admission against the check's
    /// retained prefix (including observations held in its draft).
    pub fn prepare_checked_initializer_transfer(
        &self,
        records: &SemanticRecords<'_>,
        retained: &SemanticInputReceipt,
        initializer: &SemanticInputReceipt,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.prepare_initializer_transfer_against(
            records,
            retained,
            [(initializer, true)],
            RetainedProvenance::Scoped,
        )
    }

    fn prepare_initializer_transfer_against<'selected>(
        &self,
        records: &SemanticRecords<'_>,
        baseline: &SemanticInputReceipt,
        selections: impl IntoIterator<Item = (&'selected SemanticInputReceipt, bool)>,
        residual: RetainedProvenance,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        use super::source_members::{SourceRead, SourceReadKey};
        self.source_admission_backing(records)?;
        let SemanticConstructionBacking::Image {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let facets = super::source_members::try_borrow_records(member_facets)?;
        let reader_pins = super::source_members::try_borrow_records(&records.aggregates)?;
        let mut transferred_content = super::source_members::SourceReads::default();
        let projected = selections
            .into_iter()
            .map(|(receipt, initializer)| {
                let mut projected = std::borrow::Cow::Borrowed(receipt);
                if !initializer {
                    return projected;
                }
                for (key, read) in &receipt.source_members {
                    let proof = match read {
                        SourceRead::SelectedShape(_) => reader_pins.closing_content_provenance(
                            &baseline.source_members, read, &facets,
                        ),
                        SourceRead::SelectedNamespace(_) => reader_pins.frozen_content_provenance(
                            &baseline.source_members, read, &facets,
                        ),
                        _ => None,
                    };
                    let Some(content) = proof else { continue };
                    let content_key = SourceReadKey::Content(read.aggregate_id());
                    if content.authenticate_image(source, &facets).is_err() {
                        continue;
                    }
                    if let Some(incoming) = receipt.source_members.get(&content_key) {
                        if !incoming.same_facet(content) { continue; }
                    } else {
                        transferred_content.entry(content_key).or_insert_with(|| content.clone());
                    }
                    projected.to_mut().source_members.remove(key);
                }
                for (content_key, read) in &receipt.source_members {
                    let SourceReadKey::Content(id) = content_key else { continue };
                    let shape_key = SourceReadKey::SelectedShape(*id);
                    let Some(completed) = facets.completed_composition(*id) else { continue };
                    let Some(content) = read.content_publication() else { continue };
                    let pin = receipt.aggregates.binary_search_by_key(id, |(key, _)| *key).ok();
                    let selected_completion = match baseline.aggregates.binary_search_by_key(id, |(key, _)| *key) {
                        Ok(index) => Arc::ptr_eq(&baseline.aggregates[index].1, completed.definition()),
                        Err(_) => {
                            // The result image can inherit an exact completion even when the
                            // checker retains its lexical predecessor. Discharge only the exact
                            // duplicate Content on a local copy; keep all independent reads.
                            let mut result_reads = baseline.source_members.clone();
                            if result_reads.get(content_key).is_some_and(|old| old.same_facet(read)) {
                                result_reads.remove(content_key);
                            }
                            !result_reads.conflicts_with_completed_record(completed.definition())
                                && source.aggregates().get(*id).is_some_and(|record| Arc::ptr_eq(record, completed.definition()))
                        }
                    };
                    let exact_composed_companion = pin.is_some_and(|index| {
                        Arc::ptr_eq(completed.definition(), &receipt.aggregates[index].1)
                            && baseline.source_members.get(content_key).is_some_and(|retained| retained.same_facet(read))
                            && read.authenticate_image(source, &facets).is_ok()
                    });
                    if pin.is_some_and(|index| !Arc::ptr_eq(content.definition(), &receipt.aggregates[index].1)) && !exact_composed_companion
                        || !completed.retains_lexical_content(content)
                        || !selected_completion
                        || projected.source_members.get(&shape_key).is_some_and(|read| {
                            !matches!(read, SourceRead::SelectedShape(shape) if content.closes_shape(shape))
                        })
                    {
                        continue;
                    }
                    let projected = projected.to_mut();
                    if let Some(index) = pin { projected.aggregates[index].1 = Arc::clone(completed.definition()); }
                    projected.source_members.remove(content_key);
                    projected.source_members.remove(&shape_key);
                }
                // Decide Content before discharging paired Shape evidence.
                // Removing the Shape must not authorize skipping a required Content read.
                for (key, read) in &receipt.source_members {
                    let id = match key {
                        SourceReadKey::SelectedShape(id)
                        | SourceReadKey::SelectedNamespace(id)
                        | SourceReadKey::SelectedMemberType(id, _) => *id,
                        _ => continue,
                    };
                    let Some(completed) = facets.completed_composition(id) else { continue };
                    // Receipt encoding can elide a whole pin already covered by a
                    // source observation. Use the same physical pins as admission.
                    if !reader_pins.get(&id).is_some_and(|pin| Arc::ptr_eq(pin, completed.definition())) {
                        continue;
                    }
                    let mut pin = None;
                    if !receipt.pins_aggregate(completed.definition()) {
                        // A namespace-only initializer did not select another
                        // physical record. Carry the receiver's exact layout
                        // proof instead of reselecting the lexical namespace.
                        if !matches!(read, SourceRead::SelectedNamespace(_))
                            || receipt.contains_source_content(id)
                            || projected.source_members.conflicts_with_completed_record(completed.definition())
                        {
                            continue;
                        }
                        match projected.aggregates.binary_search_by_key(&id, |(key, _)| *key) {
                            Ok(index) if !Arc::ptr_eq(&projected.aggregates[index].1, completed.definition()) => continue,
                            Ok(_) => {},
                            Err(index) => pin = Some(index),
                        }
                    }
                    if receipt.contains_source_content(id) {
                        if matches!(read, SourceRead::SelectedShape(shape) if completed.completes(shape))
                            && read.authenticate_image(source, &facets).is_ok()
                        {
                            projected.to_mut().source_members.remove(key);
                        }
                        continue;
                    }
                    if match read {
                            SourceRead::SelectedShape(shape) => completed.completes(shape)
                                || completed.retains_lexical_shape(shape),
                            SourceRead::SelectedNamespace(namespace) => completed.shape().uses_namespace(namespace),
                            SourceRead::SelectedMemberType(_) => completed.shape().selected_inputs().iter().any(|inputs| {
                                inputs.source_members.get(key).is_some_and(|paired| paired.same_facet(read))
                            }),
                            _ => false,
                        }
                        && read.authenticate_image(source, &facets).is_ok()
                    {
                        let projected = projected.to_mut();
                        if let Some(index) = pin {
                            projected.aggregates.insert(index, (id, Arc::clone(completed.definition())));
                        }
                        projected.source_members.remove(key);
                    }
                }
                projected
            })
            .collect::<Vec<_>>();
        drop(reader_pins);
        drop(facets);
        // Admit independent inputs before transferring the writer proofs. In
        // particular, a separate Shape receipt must still face the frozen guard.
        let mut admitted = self.prepare_receipts_against(
            &records.aggregates,
            Some(baseline),
            projected.iter().map(AsRef::as_ref),
            None,
            residual,
        )?;
        if transferred_content.values().next().is_some() {
            let mut proof = SemanticInputReceipt {
                owner: self.owner,
                image_revision: Some(source.revision()),
                types: Vec::new(),
                constants: Vec::new(),
                nominal_aggregates: Vec::new(),
                aggregates: Vec::new(),
                source_members: transferred_content,
            };
            for content in proof.source_members.values() {
                content.authenticate_image(source, &admitted.prepared_facets)?;
                let definition = content
                    .content_publication()
                    .expect("transferred writer")
                    .definition();
                if admitted
                    .receipt
                    .source_members
                    .conflicts_with_completed_record(definition)
                {
                    return Err(SemanticInputError::ChangedAggregate(definition.id));
                }
                proof
                    .aggregates
                    .push((definition.id, Arc::clone(definition)));
            }
            admitted.receipt.merge_selected(&proof)?;
        }
        Ok(admitted)
    }

    /// Extend an authenticated image without reselecting its retained Shape.
    pub(super) fn prepare_frozen_extension<'selected>(
        &self,
        retained: &SemanticInputReceipt,
        selections: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.prepare_receipts_against(
            &self.aggregates,
            Some(retained),
            selections,
            None,
            RetainedProvenance::Frozen,
        )
    }

    /// Admit the selected inputs against this operation's record scope, not
    /// against another reader's whole-record pins on the shared construction.
    /// The scope must originate from this construction's exact backing.
    pub fn prepare_scoped_receipts<'selected>(
        &self,
        records: &SemanticRecords<'_>,
        retained: &SemanticInputReceipt,
        selections: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.source_admission_backing(records)?;
        self.prepare_receipts_against(
            &records.aggregates,
            Some(retained),
            selections,
            None,
            RetainedProvenance::Scoped,
        )
    }

    /// Admit a placed operand's result, not a second selection of the layout
    /// used to place it. Only the receiver's retained writer of the exact
    /// placement Shape may discharge that Shape; independent reads still join
    /// through ordinary scoped admission.
    pub fn prepare_scoped_placed_value(
        &self,
        records: &SemanticRecords<'_>,
        retained: &SemanticInputReceipt,
        selected: &SemanticInputReceipt,
        placement_layouts: &[SemanticInputReceipt],
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        use std::borrow::Cow;

        use super::source_members::{SourceRead, SourceReadKey};

        self.source_admission_backing(records)?;
        let SemanticConstructionBacking::Image {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let pins = super::source_members::try_borrow_records(&records.aggregates)?;
        let facets = super::source_members::try_borrow_records(member_facets)?;
        let mut projected = Cow::Borrowed(selected);
        for (key, read) in &selected.source_members {
            let SourceRead::SelectedShape(shape) = read else {
                continue;
            };
            let id = shape.definition().id;
            if !placement_layouts.iter().any(|layout| {
                layout.owner == selected.owner
                    && matches!(layout.source_members.get(key),
                        Some(SourceRead::SelectedShape(placed)) if placed.same_issuance(shape))
            }) {
                continue;
            }
            let Some(proof @ SourceRead::Content(content)) =
                pins.frozen_content_provenance(&retained.source_members, read, &facets)
            else {
                continue;
            };
            if !pins
                .get(&id)
                .is_some_and(|pin| Arc::ptr_eq(pin, content.definition()))
                || selected
                    .source_members
                    .get(&SourceReadKey::Content(id))
                    .is_some_and(|incoming| !incoming.same_facet(proof))
            {
                continue;
            }
            proof.authenticate_image(source, &facets)?;
            projected.to_mut().source_members.remove(key);
        }
        drop(facets);
        drop(pins);
        self.prepare_scoped_receipts(records, retained, [projected.as_ref()])
    }

    /// Freeze this exact record scope with additional executable inputs.
    /// The retained Content's writer can prove an exact lexical predecessor
    /// without selecting it as another physical record.
    pub fn freeze_scoped_receipts<'selected>(
        &self,
        records: &SemanticRecords<'_>,
        retained: &SemanticInputReceipt,
        selections: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
    ) -> Result<(SemanticConstructionImage, SemanticInputReceipt), SemanticInputError> {
        self.source_admission_backing(records)?;
        let admission = self.prepare_receipts_against(
            &records.aggregates,
            Some(retained),
            selections,
            None,
            RetainedProvenance::ScopedFreeze,
        )?;
        let mut selected = retained.clone();
        selected.merge_selected(admission.receipt())?;
        let image = admission.freeze_selected(&selected)?;
        Ok((image, selected))
    }

    /// Discover installed compositions that completed Shapes selected by an
    /// incoming checked receipt. The receiving scope must belong to this
    /// construction. Discovering a proof does not admit it, revise either
    /// receipt, or select any aggregate record. The caller must pass the
    /// proof to `prepare_scoped_member_composition` for admission.
    pub fn installed_member_compositions_for_receipt(
        &self,
        records: &SemanticRecords<'_>,
        checked: &SemanticInputReceipt,
    ) -> Result<Vec<crate::CompletedMemberComposition>, SemanticInputError> {
        use super::source_members::SourceRead;
        self.source_admission_backing(records)?;
        if checked.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let SemanticConstructionBacking::Image { owner, .. } = &self.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let state = owner.state.stores.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => SemanticInputError::BorrowUnavailable,
            TryLockError::Poisoned(_) => SemanticInputError::Poisoned,
        })?;
        Ok(checked
            .source_members
            .values()
            .filter_map(|read| {
                let SourceRead::SelectedShape(shape) = read else {
                    return None;
                };
                if shape.owner_id() != self.owner {
                    return None;
                }
                state
                    .stores
                    .aggregates
                    .installed_composition(shape.definition().id)
                    .filter(|proof| proof.completes(shape))
                    .cloned()
            })
            .collect())
    }

    /// Prepare an issued Shape and its completed layout together, using the
    /// receiving reader's own selections. Use `merge_scoped_receipt` to
    /// retain the result before committing, including a projected lexical
    /// predecessor if the writer advanced that exact Shape.
    pub fn prepare_scoped_member_composition(
        &self,
        records: &SemanticRecords<'_>,
        retained: &SemanticInputReceipt,
        completed: &crate::CompletedMemberComposition,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        self.source_admission_backing(records)?;
        self.prepare_receipts_against(
            &records.aggregates,
            Some(retained),
            [&completed.shape().read_receipt()],
            Some(completed),
            RetainedProvenance::ExactOnly,
        )
    }

    fn prepare_receipts_against<'selected>(
        &self,
        pins: &Mutex<AggregateReadPins>,
        retained: Option<&SemanticInputReceipt>,
        selections: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
        completion: Option<&crate::CompletedMemberComposition>,
        provenance: RetainedProvenance,
    ) -> Result<PreparedSemanticValueAdmission<'_>, SemanticInputError> {
        let SemanticConstructionBacking::Image {
            owner,
            source,
            helper_types,
            helper_constants,
            nominal_shells,
            member_facets,
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if let Some(retained) = retained {
            if retained.owner != self.owner {
                return Err(SemanticInputError::DifferentOwner);
            }
            if retained.image_revision != Some(source.revision()) {
                return Err(SemanticInputError::DifferentImage);
            }
        }
        // The producer supplies immutable receipts. Copy them before taking
        // the canonical-store lock; only their admission depends on live state.
        let selections = owned_selections(self.owner, selections)?;
        let current = owner
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let types = helper_types
            .lock()
            .expect("construction helper types were poisoned");
        let constants = helper_constants
            .lock()
            .expect("construction helper constants were poisoned");
        let aggregate_pins = super::source_members::try_borrow_records(pins)?;
        let member_facets_guard = super::source_members::try_borrow_records(member_facets)?;
        let AdmittedReads {
            prepared_facets,
            receipt,
            observed_prefix,
            projected_frame,
        } = ReceiptReadView {
            current: &current,
            source,
            types: &types,
            constants: &constants,
            aggregate_pins: &aggregate_pins,
            member_facets: &member_facets_guard,
        }
        .admit(selections, retained, completion, provenance, |id| {
            Ok(super::source_members::try_borrow_records(nominal_shells)?
                .get(&id)
                .cloned())
        })?;
        Ok(PreparedSemanticValueAdmission {
            current,
            types,
            constants,
            source: Arc::clone(source),
            nominal_shells: Arc::clone(nominal_shells),
            member_facets: member_facets_guard,
            prepared_facets,
            receipt,
            observed_prefix,
            projected_frame,
        })
    }
}

fn owned_selections<'a>(
    owner: SemanticStoreOwnerId,
    inputs: impl IntoIterator<Item = &'a SemanticInputReceipt>,
) -> Result<Vec<SemanticInputReceipt>, SemanticInputError> {
    inputs
        .into_iter()
        .map(|selected| {
            if selected.owner == owner {
                Ok(selected.clone())
            } else {
                Err(SemanticInputError::DifferentOwner)
            }
        })
        .collect()
}

/// The immutable receiver used by receipt admission. The result is a delta:
/// validating drops it, while a mutable construction can publish or freeze it.
struct ReceiptReadView<'a> {
    source: &'a Arc<SemanticStoresImage>,
    current: &'a StoreState,
    types: &'a HelperTypes,
    constants: &'a HelperConstants,
    aggregate_pins: &'a AggregateReadPins,
    member_facets: &'a MemberFacets,
}

fn observed_receipt(
    selected: &SemanticInputReceipt,
    reads: &SourceReads,
) -> Result<SemanticInputReceipt, SemanticInputError> {
    let mut receipt = selected.clone();
    let mut prefix = selected.clone();
    prefix.source_members = reads.clone();
    receipt.merge_selected(&prefix)?;
    Ok(receipt)
}

struct AdmittedReads {
    prepared_facets: MemberFacets,
    receipt: SemanticInputReceipt,
    observed_prefix: SourceReads,
    projected_frame: Option<Box<ScopedFrameProjection>>,
}

impl ReceiptReadView<'_> {
    fn admit(
        self,
        mut selections: Vec<SemanticInputReceipt>,
        retained: Option<&SemanticInputReceipt>,
        completion: Option<&crate::CompletedMemberComposition>,
        provenance: RetainedProvenance,
        nominal_shell: impl Fn(AggregateId) -> Result<Option<Arc<AggregateDef>>, SemanticInputError>,
    ) -> Result<AdmittedReads, SemanticInputError> {
        let Self {
            source,
            current,
            types,
            constants,
            aggregate_pins,
            member_facets,
        } = self;
        let mut prepared_facets = member_facets.clone();
        let mut projected_frame = None;
        if let Some(completed) = completion {
            use super::source_members::{SourceRead, SourceReadKey};
            let definition = completed.definition();
            let id = definition.id;
            let key = SourceReadKey::SelectedShape(id);
            let lexical_prefix = retained.filter(|prefix| {
                matches!(prefix.source_members.get(&key), Some(SourceRead::SelectedShape(shape))
                    if completed.retains_observed_lexical_shape(shape))
            });
            let changed_shape = |read: Option<&SourceRead>| {
                matches!(read,
                Some(SourceRead::SelectedShape(shape)) if !completed.completes(shape)
                    && !(lexical_prefix.is_some() && completed.retains_observed_lexical_shape(shape)))
            };
            if aggregate_pins.conflicts_with_completed_record(definition)
                || changed_shape(aggregate_pins.source.get(&key))
                || retained.is_some_and(|receipt| {
                    receipt.aggregates.iter().any(|(selected, record)| {
                        *selected == id && !Arc::ptr_eq(record, definition)
                    }) || receipt
                        .source_members
                        .conflicts_with_completed_record(definition)
                        || changed_shape(receipt.source_members.get(&key))
                })
                || prepared_facets
                    .completed_composition(id)
                    .is_some_and(|old| !Arc::ptr_eq(old.definition(), definition))
            {
                return Err(SemanticInputError::ChangedAggregate(id));
            }
            if let Some(prefix) = lexical_prefix {
                if !current
                    .stores
                    .aggregates
                    .installed_composition(id)
                    .is_some_and(|proof| {
                        proof.completes(completed.shape())
                            && Arc::ptr_eq(proof.definition(), definition)
                    })
                {
                    return Err(SemanticInputError::ChangedAggregate(id));
                }
                let mut dependencies = super::image_records::FrameFacetDependencies::default();
                let projected = super::image_records::project_frame_facets(
                    prefix,
                    completed,
                    &mut dependencies,
                )
                .expect("the prefix selects the writer's exact lexical Shape");
                // The projected reads won't be replayed as receiver facets.
                // Authenticate the actual issued reads before using their
                // dependencies or replacing the ambient lexical Shape.
                for (key, read) in &prefix.source_members {
                    if !projected.source_members.contains_key(key) {
                        read.authenticate_live(current, source.owner_id())?;
                    }
                }
                prepared_facets.remove_observed_lexical_shape(completed);
                selections.extend(dependencies.receipts);
                projected_frame = Some(Box::new(ScopedFrameProjection {
                    original: prefix.clone(),
                    projected,
                }));
            }
        }
        let retained = projected_frame
            .as_ref()
            .map(|frame| &frame.projected)
            .or(retained);
        let retain_scoped_content_provenance = matches!(
            provenance,
            RetainedProvenance::Scoped | RetainedProvenance::ScopedFreeze
        );
        let mut admitted_publications = jai_base::HashSet::default();
        let empty_receipt = || SemanticInputReceipt {
            owner: source.owner_id(),
            image_revision: Some(source.revision()),
            types: Vec::new(),
            constants: Vec::new(),
            aggregates: Vec::new(),
            nominal_aggregates: Vec::new(),
            source_members: SourceReads::default(),
        };
        let mut receipt: Option<SemanticInputReceipt> = None;
        let mut observed_prefix = SourceReads::default();
        for mut normalized in selections {
            let mut dependencies = empty_receipt();
            let direct_reads = normalized.source_members.clone();
            if let Some(retained) = retained {
                let mut already_retained = Vec::new();
                for (key, read) in &normalized.source_members {
                    use super::source_members::SourceRead;
                    // A completed child can carry its reader's exact prefix
                    // back to it. Re-authenticate that Content observation;
                    // do not select it as current again in this scope.
                    let retained_content =
                        matches!(read, super::source_members::SourceRead::Content(_))
                            && retained
                                .source_members
                                .get(key)
                                .is_some_and(|original| original.same_facet(read));
                    // Executable sealing can replay the entry's own lexical
                    // read after that reader has pinned the physical Content.
                    // Its exact issued closure is already in the prefix; it
                    // is not a request to select another physical record.
                    let retained_namespace = matches!(provenance, RetainedProvenance::ScopedFreeze)
                        && matches!((retained.source_members.get(key), read),
                            (Some(super::source_members::SourceRead::SelectedNamespace(old)),
                                super::source_members::SourceRead::SelectedNamespace(new))
                                if old.same_read(new));
                    // Scoped import may return the very Content the receiver
                    // already holds alongside the earlier Shape it closed.
                    // Authenticate the writer before removing either facet;
                    // an independent Shape is still a new selection.
                    let paired_scoped_shape = matches!(provenance, RetainedProvenance::Scoped)
                        && matches!(read, super::source_members::SourceRead::SelectedShape(_))
                        && {
                            let content_key =
                                super::source_members::SourceReadKey::Content(read.aggregate_id());
                            direct_reads.get(&content_key).is_some_and(|content| {
                                retained
                                    .source_members
                                    .get(&content_key)
                                    .is_some_and(|previous| previous.same_facet(content))
                            })
                        };
                    let retained_shape = matches!((retained.source_members.get(key), read),
                        (Some(SourceRead::SelectedShape(old)), SourceRead::SelectedShape(shape))
                        if old.same_issuance(shape));
                    let content_proof = match provenance {
                        RetainedProvenance::Frozen => aggregate_pins.frozen_content_provenance(
                            &retained.source_members,
                            read,
                            &prepared_facets,
                        ),
                        RetainedProvenance::ScopedFreeze => aggregate_pins
                            .closing_content_provenance(
                                &retained.source_members,
                                read,
                                &prepared_facets,
                            ),
                        RetainedProvenance::Scoped if paired_scoped_shape || retained_shape => {
                            aggregate_pins.closing_content_provenance(
                                &retained.source_members,
                                read,
                                &prepared_facets,
                            )
                        },
                        _ => None,
                    }
                    .or_else(|| {
                        retain_scoped_content_provenance
                            .then(|| {
                                aggregate_pins.scoped_namespace_provenance(
                                    &retained.source_members,
                                    read,
                                    &prepared_facets,
                                )
                            })
                            .flatten()
                    });
                    if retained_content || retained_namespace || content_proof.is_some() {
                        // The retained Content may be the only direct facet
                        // in this image. In that case its original writer is
                        // the issuer of the authenticated predecessor read.
                        content_proof
                            .unwrap_or(read)
                            .authenticate_image(source, &prepared_facets)?;
                        if observed_prefix
                            .get(key)
                            .is_some_and(|old| !old.same_facet(read))
                        {
                            return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
                        }
                        observed_prefix.insert(*key, read.clone());
                        already_retained.push(*key);
                    }
                }
                for key in already_retained {
                    normalized.source_members.remove(&key);
                }
            }
            // An incoming closed Shape is provenance, not another layout
            // selection, when this reader already pins its exact Content.
            let mut closed_shapes = Vec::new();
            for (key, read) in &normalized.source_members {
                use super::source_members::{SourceRead, SourceReadKey};
                let SourceRead::SelectedShape(shape) = read else {
                    continue;
                };
                let id = shape.definition().id;
                let Some(content_read @ SourceRead::Content(_)) =
                    normalized.source_members.get(&SourceReadKey::Content(id))
                else {
                    continue;
                };
                let Some(content) = content_read.content_publication() else {
                    continue;
                };
                if !aggregate_pins
                    .get(&id)
                    .is_some_and(|pin| Arc::ptr_eq(pin, content.definition()))
                    || !content.closes_shape(shape)
                {
                    continue;
                }
                read.authenticate_image(source, &prepared_facets)?;
                content_read.authenticate_image(source, &prepared_facets)?;
                closed_shapes.push(*key);
            }
            for key in closed_shapes {
                normalized.source_members.remove(&key);
            }
            super::source_members::require_frozen_content(
                aggregate_pins,
                source,
                normalized.source_members.values().filter(|read| {
                    // A paired Shape is evidence for the completed record,
                    // not a second whole-record selection in this reader.
                    let super::source_members::SourceRead::SelectedShape(shape) = read else {
                        return true;
                    };
                    if completion.is_some_and(|completed| completed.completes(shape)) {
                        return false;
                    }
                    // Keep the original in `normalized` for admission below. A scoped
                    // pair already pinned by this reader is not a new layout read.
                    !(matches!(provenance, RetainedProvenance::Scoped)
                        && retained.is_some_and(|prefix| {
                            aggregate_pins.repeats_scoped_shape_pair(
                                prefix,
                                &direct_reads,
                                read,
                                &prepared_facets,
                            )
                        }))
                }),
                |_| false,
            )?;
            for read in normalized.source_members.values() {
                prepared_facets.admit_selected_read(
                    read,
                    current,
                    source,
                    &mut dependencies,
                    &mut admitted_publications,
                )?;
            }
            if let Some(completed) = completion {
                prepared_facets.insert_completed_composition(completed.clone());
            }
            dependencies.project_nested_predecessors(
                aggregate_pins,
                Some(&normalized.source_members),
                source,
                &prepared_facets,
            )?;
            super::source_members::require_frozen_content(
                aggregate_pins,
                source,
                dependencies.source_members.values().filter(|read| {
                    // This exact Namespace is provenance of the completed Shape,
                    // not a request to select its lexical record over the pin.
                    !matches!(read, super::source_members::SourceRead::SelectedNamespace(namespace)
                    if completion.is_some_and(|completed| {
                        completed.shape().uses_namespace(namespace)
                            && aggregate_pins.get(&completed.definition().id)
                                .is_some_and(|pin| Arc::ptr_eq(pin, completed.definition()))
                    }))
                }),
                |namespace| {
                    use super::source_members::{SourceRead, SourceReadKey};
                    // Only a direct Shape that passed both the frozen guard
                    // and admission above can authorize its own Namespace.
                    matches!(
                        normalized.source_members.get(&SourceReadKey::SelectedShape(namespace.definition().id)),
                        Some(SourceRead::SelectedShape(shape))
                            if !completion.is_some_and(|completed| completed.completes(shape))
                                && shape.uses_namespace(namespace)
                    )
                },
            )?;
            normalized.image_revision = Some(source.revision());
            normalized
                .source_members
                .refresh_for_image(source, &prepared_facets)?;
            normalized.merge_selected(&dependencies)?;
            validate_value_records(
                source,
                &current.stores,
                types,
                constants,
                normalized.types.iter().map(|(id, record)| (*id, record)),
                normalized
                    .constants
                    .iter()
                    .map(|(id, record)| (*id, record)),
            )?;
            // A child may encode the receiver's exact Content as a whole
            // record. Keep the receiver's authenticated Content selection
            // rather than replaying the redundant pin against its backing.
            if let Some(retained) = retained {
                use super::source_members::{SourceRead, SourceReadKey};
                let mut redundant = std::collections::BTreeSet::new();
                for (id, expected) in &normalized.aggregates {
                    let Some(read @ SourceRead::Content(content)) =
                        retained.source_members.get(&SourceReadKey::Content(*id))
                    else {
                        continue;
                    };
                    if !Arc::ptr_eq(content.definition(), expected)
                        || normalized.source_members.values().any(|read| {
                            read.aggregate_id() == *id && !matches!(read, SourceRead::Namespace(_))
                        })
                    {
                        continue;
                    }
                    if let Some(pin) = aggregate_pins.get(id)
                        && !Arc::ptr_eq(pin, expected)
                    {
                        let Some(shape_read @ SourceRead::SelectedShape(shape)) = retained
                            .source_members
                            .get(&SourceReadKey::SelectedShape(*id))
                        else {
                            continue;
                        };
                        if !content.publication().accepts_shape_pin(shape, pin)
                            || !direct_reads
                                .get(&SourceReadKey::Content(*id))
                                .is_some_and(|incoming| incoming.same_facet(read))
                        {
                            continue;
                        }
                        // The child's complete pin encodes the Content that
                        // closed our exact Shape, not a second physical read.
                        shape_read.authenticate_image(source, member_facets)?;
                    }
                    read.authenticate_image(source, member_facets)?;
                    redundant.insert(*id);
                }
                normalized
                    .aggregates
                    .retain(|(id, _)| !redundant.contains(id));
            }
            for (id, expected) in &normalized.aggregates {
                let pin = aggregate_pins.get(id);
                let captured = pin.or_else(|| source.aggregates().get(*id));
                let admitted =
                    prepared_facets.admitted_dependency_record(*id, &normalized.source_members);
                // A child can return the caller's exact record alongside an
                // already-retained member facet. An ambient facet is not a
                // new selection in this reader. A namespace receipt adds
                // membership evidence, not a physical record selection.
                // The retained prefix may carry its exact pin as Content instead.
                if captured.is_some_and(|record| Arc::ptr_eq(record, expected))
                    && retained.is_some_and(|receipt| {
                        receipt
                            .aggregates
                            .binary_search_by_key(id, |(id, _)| *id)
                            .is_ok_and(|index| Arc::ptr_eq(&receipt.aggregates[index].1, expected))
                            || receipt
                                .source_members
                                .get(&super::source_members::SourceReadKey::Content(*id))
                                .is_some_and(|read| {
                                    read.content_publication().is_some_and(|content| {
                                        Arc::ptr_eq(content.definition(), expected)
                                    }) && read.authenticate_image(source, member_facets).is_ok()
                                })
                    })
                    && !normalized.source_members.values().any(|read| {
                        read.aggregate_id() == *id
                            && !matches!(read, super::source_members::SourceRead::Namespace(_))
                    })
                {
                    continue;
                }
                // Issued products complete partial captures. A completed
                // capture keeps its exact content even when another is issued.
                if let (Some(captured), Some(admitted)) = (captured, admitted)
                    && captured.source_complete
                    && !Arc::ptr_eq(captured, admitted)
                    // The immutable source is also the backing for newer
                    // selected shapes. Shadowing that fallback does not
                    // replace an independent whole-record pin.
                    && !(pin.is_none()
                        && retained.is_some_and(|receipt| {
                            use super::source_members::{SourceRead, SourceReadKey};
                            let Some(read @ SourceRead::SelectedShape(shape)) =
                                receipt.source_members.get(&SourceReadKey::SelectedShape(*id))
                            else {
                                return false;
                            };
                            Arc::ptr_eq(shape.definition(), admitted)
                                && read.authenticate_image(source, member_facets).is_ok()
                        }))
                    // The source-publication admission already authenticated
                    // this exact successor against the immutable backing.
                    // A companion pin is another encoding of that same read,
                    // not authority for a different record or a dependency's
                    // synthesized Content.
                    && !(pin.is_none()
                        && Arc::ptr_eq(admitted, expected)
                        && retained.is_none_or(|receipt| {
                            receipt
                                .aggregates
                                .binary_search_by_key(id, |(key, _)| *key)
                                .ok()
                                .is_none_or(|index| Arc::ptr_eq(&receipt.aggregates[index].1, expected))
                                && !receipt.source_members.conflicts_with_completed_record(expected)
                        })
                        && direct_reads
                            .get(&super::source_members::SourceReadKey::Content(*id))
                            .and_then(super::source_members::SourceRead::content_publication)
                            .is_some_and(|content| Arc::ptr_eq(content.definition(), expected)))
                {
                    return Err(SemanticInputError::ChangedAggregate(*id));
                }
                if let Some(original) = admitted.or(captured) {
                    if !Arc::ptr_eq(original, expected) {
                        return Err(SemanticInputError::ChangedAggregate(*id));
                    }
                } else {
                    let actual = current.stores.aggregates.get(*id);
                    let accepted = actual.is_some_and(|actual| Arc::ptr_eq(actual, expected));
                    if !accepted {
                        return Err(SemanticInputError::ChangedAggregate(*id));
                    }
                }
            }
            for (id, key, aggregate_source) in &normalized.nominal_aggregates {
                let original = source.aggregates().get(*id);
                let current_record = current.stores.aggregates.get(*id);
                let identity_matches = |record: &AggregateDef| {
                    &record.key == key && record.source == *aggregate_source
                };
                if original.is_some_and(|record| !identity_matches(record))
                    || (original.is_none()
                        && current_record.is_none_or(|record| !identity_matches(record)))
                {
                    return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                }
                if nominal_shell(*id)?
                    .as_ref()
                    .is_some_and(|record| !identity_matches(record))
                {
                    return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                }
            }
            for read in normalized.source_members.values() {
                read.authenticate_image(source, &prepared_facets)?;
            }
            if let Some(receipt) = &mut receipt {
                receipt.merge_selected(&normalized)?;
            } else {
                receipt = Some(normalized);
            }
        }
        let receipt = receipt.unwrap_or_else(empty_receipt);
        Ok(AdmittedReads {
            prepared_facets,
            receipt,
            observed_prefix,
            projected_frame,
        })
    }
}

impl SemanticConstructionImage {
    /// Seal a group of selected inputs directly against this immutable image.
    /// The returned image contains the helpers proven by the group, not every
    /// read available in the source. No construction or live input is mutated.
    pub fn seal_receipts<'a>(
        &self,
        owner: &SemanticStoreOwner,
        selections: impl IntoIterator<Item = &'a SemanticInputReceipt>,
    ) -> Result<(Self, SemanticInputReceipt), SemanticInputError> {
        self.seal_receipts_against(owner, None, selections, false)
            .map(|(image, receipt, _)| (image, receipt))
    }

    pub(super) fn seal_receipts_against<'a>(
        &self,
        owner: &SemanticStoreOwner,
        prefix: Option<&SemanticInputReceipt>,
        selections: impl IntoIterator<Item = &'a SemanticInputReceipt>,
        observe: bool,
    ) -> Result<(Self, SemanticInputReceipt, Option<SemanticInputReceipt>), SemanticInputError>
    {
        if self.owner != owner.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        let selections = owned_selections(self.owner, selections)?;
        let current = owner
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let admitted = ReceiptReadView {
            source: &self.source,
            current: &current,
            types: &self.helper_types,
            constants: &self.helper_constants,
            aggregate_pins: &self.aggregate_pins,
            member_facets: &self.member_facets,
        }
        .admit(
            selections,
            prefix,
            None,
            if prefix.is_some() {
                RetainedProvenance::Frozen
            } else {
                RetainedProvenance::ExactOnly
            },
            |id| Ok(self.nominal_shells.get(&id).cloned()),
        )?;
        let mut receipt;
        let selected = match prefix {
            Some(original) => {
                receipt = original.clone();
                receipt.merge_selected(&admitted.receipt)?;
                &receipt
            },
            None => &admitted.receipt,
        };
        let image = FreezeReadView {
            source: &self.source,
            current: &current,
            types: &self.helper_types,
            constants: &self.helper_constants,
            member_facets: &admitted.prepared_facets,
            admitted: &admitted.receipt,
        }
        .freeze(selected, prefix, || Ok(self.nominal_shells.clone()))?;
        let observed = observe
            .then(|| observed_receipt(&admitted.receipt, &admitted.observed_prefix))
            .transpose()?;
        Ok((image, selected.clone(), observed))
    }
}

impl SemanticStoreOwner {
    /// Check a group of selected receipts as a single admission against this
    /// source image. Helpers may be authenticated by the live issuing owner;
    /// the check grants no helper, changes no image and publishes no reads.
    pub(super) fn validate_source_receipts<'a>(
        &self,
        source: Arc<SemanticStoresImage>,
        selections: impl IntoIterator<Item = &'a SemanticInputReceipt>,
    ) -> Result<(), SemanticInputError> {
        self.prepare_source_receipts(&source, selections)
            .map(|_| ())
    }

    fn prepare_source_receipts<'a>(
        &self,
        source: &Arc<SemanticStoresImage>,
        selections: impl IntoIterator<Item = &'a SemanticInputReceipt>,
    ) -> Result<(StoreStateGuard<'_>, AdmittedReads), SemanticInputError> {
        let member_facets = self.source_member_facets(source)?;
        let selections = owned_selections(self.owner_id(), selections)?;
        let current = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let admitted = ReceiptReadView {
            source,
            current: &current,
            types: &Default::default(),
            constants: &Default::default(),
            aggregate_pins: &Default::default(),
            member_facets: &member_facets,
        }
        .admit(
            selections,
            None,
            None,
            RetainedProvenance::ExactOnly,
            |_| Ok(None),
        )?;
        Ok((current, admitted))
    }
}

pub(super) fn admit_value_records<'records>(
    source: &SemanticStoresImage,
    current: &SemanticSourceStores,
    types: &mut HelperTypes,
    constants: &mut HelperConstants,
    selected_types: impl Iterator<Item = (TypeId, &'records Arc<Type>)> + Clone,
    selected_constants: impl Iterator<Item = (ConstId, &'records Arc<ConstantValue>)> + Clone,
) -> Result<(), SemanticInputError> {
    validate_value_records(
        source,
        current,
        types,
        constants,
        selected_types.clone(),
        selected_constants.clone(),
    )?;
    types.extend_changed(selected_types.map(|(id, record)| (id, Arc::clone(record))));
    constants.extend_changed(selected_constants.map(|(id, record)| (id, Arc::clone(record))));
    Ok(())
}

pub(super) fn validate_value_records<'records>(
    source: &SemanticStoresImage,
    current: &SemanticSourceStores,
    types: &HelperTypes,
    constants: &HelperConstants,
    selected_types: impl Iterator<Item = (TypeId, &'records Arc<Type>)>,
    selected_constants: impl Iterator<Item = (ConstId, &'records Arc<ConstantValue>)>,
) -> Result<(), SemanticInputError> {
    for (id, record) in selected_types {
        if current
            .types
            .get_shared(id)
            .is_none_or(|actual| !Arc::ptr_eq(&actual, record))
            || source
                .types()
                .get_shared(id)
                .or_else(|| types.get(&id).cloned())
                .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
        {
            return Err(SemanticInputError::ChangedType(id));
        }
    }
    for (id, record) in selected_constants {
        if current
            .constants
            .get_shared(id)
            .is_none_or(|actual| !Arc::ptr_eq(&actual, record))
            || source
                .constants()
                .get_shared(id)
                .or_else(|| constants.get(&id).cloned())
                .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
        {
            return Err(SemanticInputError::ChangedConstant(id));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PrimitiveType;

    #[test]
    fn value_walk_visits_dense_sparse_and_private_ids_once_in_edge_order() {
        let first = TypeId(63);
        let next = TypeId(64);
        let last_dense = TypeId(2047);
        let first_sparse = TypeId(2048);
        let private = TypeId(jai_base::PRIVATE_SEMANTIC_RECORD_BIT | first.0);
        let absent = TypeId(u32::MAX);
        let interned = ConstId::Interned(63);
        let published = ConstId::PublishedImage(63);
        let mut types = Vec::new();
        let mut constants = Vec::new();
        walk_value_record_closure(
            [
                ConstantReference::Type(first_sparse),
                ConstantReference::Type(last_dense),
                ConstantReference::Type(absent),
                ConstantReference::Type(absent),
                ConstantReference::Type(private),
                ConstantReference::Type(next),
                ConstantReference::Constant(interned),
                ConstantReference::Constant(published),
                ConstantReference::Type(first),
            ],
            |id| {
                types.push(id);
                let pointee = match id {
                    id if id == first => next,
                    id if id == next => private,
                    id if id == private => first,
                    _ => return Ok(None),
                };
                Ok(Some(Type::Pointer {
                    pointee,
                    typed: true,
                }))
            },
            |id| {
                constants.push(id);
                Ok(Some(ConstantValue::Type(first)))
            },
        )
        .unwrap();
        assert_eq!(types, [
            first,
            next,
            private,
            absent,
            last_dense,
            first_sparse
        ]);
        assert_eq!(constants, [published, interned]);
    }

    #[test]
    fn dropped_value_admission_keeps_the_original_construction_input() {
        let owner = SemanticStoreOwner::new();
        let source = Arc::new(owner.snapshot());
        let target = owner.construction_for_image(Arc::clone(&source)).unwrap();
        let element = owner.intern_type(Type::Primitive(PrimitiveType::U64));
        let ty = owner.intern_type(Type::FixedArray {
            element,
            length: 17,
        });
        let constant = owner.intern_constant(ConstantValue::Type(ty));
        let selected = owner.records().selected_values([ty], [constant]).unwrap();
        drop(target.prepare_selected_values(&selected).unwrap());
        assert!(target.records().type_record(ty).is_none());
        assert!(target.records().constant_record(constant).is_none());
        let receipt = target.prepare_selected_values(&selected).unwrap().commit();
        assert!(target.records().type_record(ty).is_some());
        assert!(target.records().constant_record(constant).is_some());
        assert!(source.records().type_record(ty).is_none());
        assert_eq!(receipt.owner_id(), owner.owner_id());
    }

    #[test]
    fn late_selected_input_conflict_keeps_both_construction_and_receipt_unchanged() {
        let owner = SemanticStoreOwner::new();
        let target = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let constant = owner.intern_constant(ConstantValue::Integer(37.into()));
        let selected = owner.records().selected_values([], [constant]).unwrap();
        let mut receipt = target.admit_selected_values(&selected).unwrap();
        receipt.constants[0].1 = Arc::new(ConstantValue::Integer(91.into()));
        let before = receipt.clone();
        let element = owner.intern_type(Type::Primitive(PrimitiveType::U64));
        let ty = owner.intern_type(Type::FixedArray {
            element,
            length: 17,
        });
        let selected = owner.records().selected_values([ty], [constant]).unwrap();
        let admission = target.prepare_selected_values(&selected).unwrap();
        assert!(matches!(
            receipt.prepare_merge_selected(admission.receipt()),
            Err(SemanticInputError::ChangedConstant(id)) if id == constant
        ));
        drop(admission);
        assert!(receipt.same_inputs(&before));
        assert!(target.records().type_record(ty).is_none());
        assert_eq!(
            target.records().constant_record(constant).as_deref(),
            Some(&ConstantValue::Integer(37.into())),
        );
    }

    #[test]
    fn selected_binding_closure_extends_helpers_without_adopting_the_live_world() {
        let owner = SemanticStoreOwner::new();
        let source = Arc::new(owner.snapshot());
        let target = owner.construction_for_image(Arc::clone(&source)).unwrap();
        let frozen = owner
            .construction_for_image(Arc::clone(&source))
            .unwrap()
            .seal()
            .unwrap();
        let element = owner.intern_type(Type::Primitive(PrimitiveType::U64));
        let array = owner.intern_type(Type::FixedArray { element, length: 1 });
        let view = owner.intern_type(Type::ArrayView { element });
        let leaf = owner.intern_constant(ConstantValue::Integer(29.into()));
        let storage = owner.intern_constant(ConstantValue::ArrayStorage {
            ty: array,
            fields: vec![(None, leaf)],
            trailing_bytes: vec![],
        });
        let descriptor = owner.intern_constant(ConstantValue::ArrayDescriptor {
            ty: view,
            data: storage,
            count: 1.into(),
            capacity: None,
        });
        let unrelated = owner.intern_type(Type::Pointer {
            pointee: view,
            typed: true,
        });
        let selected = owner.records().selected_values([], [descriptor]).unwrap();
        target
            .admit_selected_values(&selected)
            .expect("admit selected binding closure");
        let records = target.records();
        assert_eq!(
            records.type_record(array).as_deref(),
            Some(&Type::FixedArray { element, length: 1 })
        );
        assert_eq!(
            records.type_record(view).as_deref(),
            Some(&Type::ArrayView { element })
        );
        assert_eq!(
            records.constant_record(leaf).as_deref(),
            Some(&ConstantValue::Integer(29.into()))
        );
        assert!(records.constant_record(storage).is_some());
        assert!(records.constant_record(descriptor).is_some());
        assert!(records.type_record(unrelated).is_none());
        assert!(source.records().type_record(array).is_none());
        assert!(frozen.image_records().type_record(array).is_none());
    }

    #[test]
    fn selected_binding_closure_retains_generic_header_constraints_and_typed_defaults() {
        let owner = SemanticStoreOwner::new();
        let target = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let element = owner.intern_type(Type::Primitive(PrimitiveType::U8));
        let view = owner.intern_type(Type::ArrayView { element });
        let constraint = owner.intern_type(Type::Pointer {
            pointee: view,
            typed: true,
        });
        let type_type = owner.intern_type(Type::Primitive(PrimitiveType::Type));
        let default = owner.intern_constant(ConstantValue::Type(view));
        let procedure = owner.intern_type(Type::Procedure {
            parameters: vec![],
            returns: vec![],
            return_names: vec![],
            directives: Default::default(),
            must_returns: vec![],
            generic_parameters: vec![crate::GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: Some(crate::GenericRestriction::TypeSet {
                    name: "Allowed".into(),
                    types: vec![constraint],
                }),
                compile_time: false,
                identity: None,
                default: crate::GenericParameterDefault::Value(crate::TypedConstant {
                    ty: type_type,
                    value: default,
                }),
            }],
            calling_convention: crate::CallingConvention::Jai,
            context: true,
            variadic_parameter: None,
            specialization_key: vec![],
        });
        let selected = owner.records().selected_values([procedure], []).unwrap();
        target
            .admit_selected_values(&selected)
            .expect("admit selected generic header closure");
        let records = target.records();
        assert_eq!(
            records.type_record(constraint).as_deref(),
            Some(&Type::Pointer {
                pointee: view,
                typed: true
            })
        );
        assert_eq!(
            records.type_record(view).as_deref(),
            Some(&Type::ArrayView { element })
        );
        assert_eq!(
            records.constant_record(default).as_deref(),
            Some(&ConstantValue::Type(view))
        );
    }

    #[test]
    fn selected_binding_values_refuse_a_copied_issuer_even_with_identical_records() {
        let owner = SemanticStoreOwner::new();
        let ty = owner.intern_type(Type::Pointer {
            pointee: owner.intern_type(Type::Primitive(PrimitiveType::U64)),
            typed: true,
        });
        let value = owner.intern_constant(ConstantValue::Integer(41.into()));
        let selected = owner.records().selected_values([ty], [value]).unwrap();
        let copy = SemanticStoreOwner::from_fixture_stores(owner.snapshot().stores().clone());
        let target = copy
            .construction_for_image(Arc::new(copy.snapshot()))
            .unwrap();
        assert!(Arc::ptr_eq(
            &owner.records().type_record(ty).unwrap(),
            &target.records().type_record(ty).unwrap()
        ));
        assert_eq!(
            target.admit_selected_values(&selected).unwrap_err(),
            SemanticInputError::DifferentOwner
        );
    }

    #[test]
    fn definition_record_scopes_keep_nested_pins_without_inheriting_other_children() {
        let owner = SemanticStoreOwner::new();
        let value = owner.intern_constant(ConstantValue::Integer(53.into()));
        let ty = owner.intern_type(Type::Primitive(PrimitiveType::U64));
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let first = construction.record_scope().unwrap();
        let second = construction.record_scope().unwrap();
        first.type_record(ty).unwrap();
        second.constant_record(value).unwrap();
        assert_eq!(
            first
                .input_receipt()
                .types
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            [ty]
        );
        assert!(first.input_receipt().constants.is_empty());
        assert!(second.input_receipt().types.is_empty());
        assert_eq!(
            second
                .input_receipt()
                .constants
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            [value]
        );
        first.fork().constant_record(value).unwrap();
        assert_eq!(
            first
                .input_receipt()
                .constants
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            [value]
        );
    }

    #[test]
    fn selected_binding_closure_refuses_a_value_outside_its_retained_input() {
        let owner = SemanticStoreOwner::new();
        let source = owner.snapshot();
        let later = owner.intern_type(Type::Pointer {
            pointee: owner.intern_type(Type::Primitive(PrimitiveType::S64)),
            typed: true,
        });
        assert_eq!(
            source.records().selected_values([later], []).unwrap_err(),
            SemanticInputError::MissingType(later)
        );
    }
}

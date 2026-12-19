use super::*;

type RetainedLayoutDependencies = Option<(Arc<AggregateDef>, Vec<TypeId>)>;

/// Borrowed records from one immutable image, including sealed construction helpers.
///
/// Record availability establishes storage custody, not semantic completion or
/// executable authority. IDs are interpreted only within the selected image.
///
/// ```compile_fail
/// use jai_semantic_model::{SemanticImageRecords, SemanticStoreOwner};
/// fn live_records(owner: &SemanticStoreOwner) -> SemanticImageRecords<'_> {
///     owner.records()
/// }
/// ```
pub struct SemanticImageRecords<'a> {
    backing: ImmutableRecordBacking<'a>,
    executable_bodies: Option<Arc<ExecutableBodyRecords>>,
    require_source_layout: bool,
}

/// Temporary aggregate index for one exact graph seal. Conflicts are retained
/// by ID and checked only if the manifest consumes that facet.
#[derive(Default)]
struct ExecutableBodyRecords {
    aggregates: BTreeMap<AggregateId, ExecutableBodyAggregate>,
}

struct ExecutableBodyAggregate {
    nominal: Arc<AggregateDef>,
    /// At most two allocations can agree: an exact Shape and its closer.
    /// Keep both until the receiver joins, so a later ExactOnly reader of the
    /// predecessor cannot disappear behind an earlier successful promotion.
    concrete: [Option<PhysicalRecord>; 2],
    nominal_conflict: bool,
    concrete_conflict: bool,
}

/// Physical evidence from one immutable construction. An exact-only reader
/// can share its allocation but does not consent to any promotion.
enum PhysicalProof<'a> {
    ExactOnly,
    Shape(&'a SelectedMemberShape),
    Content(&'a super::source_members::PublishedSourceMembers),
    Composition(&'a CompletedMemberComposition),
}

enum RetainedPhysicalProof {
    ExactOnly,
    Shape(SelectedMemberShape),
    Content(super::source_members::PublishedSourceMembers),
    Composition(CompletedMemberComposition),
}

struct PhysicalRecord {
    definition: Arc<AggregateDef>,
    proof: RetainedPhysicalProof,
}

impl<'a> PhysicalProof<'a> {
    /// Classify a whole record already chosen for an executable. A frozen
    /// source can keep its writer's seal without admitting its Content as a
    /// reader facet. Neither the source lookup nor the seal selects a record.
    fn for_executable_record(
        image: Option<&'a SemanticConstructionImage>,
        record: &Arc<AggregateDef>,
    ) -> Self {
        let proof = Self::from_image(image, record);
        if !matches!(proof, Self::ExactOnly) || !record.source_complete {
            return proof;
        }
        let Some(image) = image else {
            return proof;
        };
        use super::source_members::SourceReadKey;
        let id = record.id;
        let reads = &image.aggregate_pins.source;
        if image.member_facets.source_content(id).is_some()
            || reads.contains_key(&SourceReadKey::Content(id))
            || reads.contains_key(&SourceReadKey::ProvisionalContent(id))
            || image.aggregate_pins.conflicts_with_completed_record(record)
        {
            return proof;
        }
        let store = image.source.aggregates();
        let Some(content) = store.issued_source_content(id) else {
            return proof;
        };
        if !store.get(id).is_some_and(|selected| Arc::ptr_eq(selected, record))
            || !content.seals_exact_record(image.owner, record)
            || image.member_facets.selected_shape(id).is_some_and(|shape| !content.closes_shape(shape))
            || reads.get(&SourceReadKey::SelectedShape(id)).is_some_and(|read| {
                !matches!(read, super::source_members::SourceRead::SelectedShape(shape) if content.closes_shape(shape))
            })
        {
            return proof;
        }
        Self::Content(content)
    }

    fn from_image(
        image: Option<&'a SemanticConstructionImage>,
        record: &Arc<AggregateDef>,
    ) -> Self {
        use super::source_members::{SourceRead, SourceReadKey};
        let Some(image) = image else {
            return Self::ExactOnly;
        };
        let id = record.id;
        let reads = &image.aggregate_pins.source;
        if reads.contains_key(&SourceReadKey::ProvisionalContent(id)) {
            return Self::ExactOnly;
        }
        if let Some(composition) = image.member_facets.completed_composition(id)
            && Arc::ptr_eq(composition.definition(), record)
            && composition.shape().owner_id() == image.owner
            && composition.shape().universe() == image.source.universe_id()
            && image
                .source
                .aggregates()
                .installed_composition(id)
                .is_none_or(|installed| {
                    Arc::ptr_eq(installed.definition(), record)
                        && installed.completes(composition.shape())
                })
            && image
                .aggregate_pins
                .get(&id)
                .is_none_or(|pin| Arc::ptr_eq(pin, record))
            && {
                let predecessor = reads.get(&SourceReadKey::Content(id)).filter(|read| {
                    read.content_publication()
                        .is_some_and(|content| composition.retains_lexical_content(content))
                        && read
                            .authenticate_image(&image.source, &image.member_facets)
                            .is_ok()
                });
                !reads.conflicts_with_completed_record_except_content(record, predecessor)
                    && frame_facets(reads, id)
                        .all(|(key, read)| writer_frame_facet(composition, key, read))
            }
        {
            return Self::Composition(composition);
        }
        if let Some(content) = image.member_facets.source_content(id)
            && Arc::ptr_eq(content.definition(), record)
            && !image.aggregate_pins.conflicts_with_completed_record(record)
            && content.authenticates_image(&image.source, &image.member_facets)
        {
            return Self::Content(content);
        }
        if !record.source_complete
            && let Some(shape) = image.member_facets.selected_shape(id)
            && Arc::ptr_eq(shape.definition(), record)
            && shape.owner_id() == image.owner
            && shape.universe() == image.source.universe_id()
        {
            let selected_shape = match reads.get(&SourceReadKey::SelectedShape(id)) {
                Some(SourceRead::SelectedShape(selected)) if selected.same_issuance(shape) => true,
                // The facet's allocation may match a read from another claim.
                // That shares a layout but cannot borrow the facet's authority.
                Some(_) => return Self::ExactOnly,
                None => false,
            };
            let pin = image.aggregate_pins.get(&id);
            if pin.is_none_or(|pin| selected_shape && Arc::ptr_eq(pin, record)) {
                // A body can select the composed Shape for layout and retain its
                // authenticated lexical Content for checking. Only that exact
                // predecessor is not an independent physical selection.
                let predecessor = reads.get(&SourceReadKey::Content(id)).filter(|read| {
                    selected_shape
                        && read.content_publication().is_some_and(|content| {
                            shape.retains_lexical_content(content)
                                && content.authenticates_image(&image.source, &image.member_facets)
                        })
                });
                if !reads.conflicts_with_completed_record_except_content(record, predecessor) {
                    return Self::Shape(shape);
                }
            }
        }
        Self::ExactOnly
    }

    /// Whether equal allocations share this same authority. ExactOnly is
    /// deliberately absorbing: unrelated participants cannot lend authority.
    fn agrees(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Shape(left), Self::Shape(right)) => left.same_issuance(right),
            (Self::Content(left), Self::Content(right)) => left.same_publication(right),
            (Self::Composition(left), Self::Composition(right)) => left.completes(right.shape()),
            _ => false,
        }
    }

    fn closes(&self, predecessor: &Self) -> bool {
        let Self::Shape(shape) = predecessor else {
            return false;
        };
        match self {
            Self::Content(content) => content.closes_shape(shape),
            Self::Composition(composition) => composition.completes(shape),
            _ => false,
        }
    }

    fn retain(self) -> RetainedPhysicalProof {
        match self {
            Self::ExactOnly => RetainedPhysicalProof::ExactOnly,
            Self::Shape(shape) => RetainedPhysicalProof::Shape(shape.clone()),
            Self::Content(content) => RetainedPhysicalProof::Content(content.clone()),
            Self::Composition(composition) => {
                RetainedPhysicalProof::Composition(composition.clone())
            },
        }
    }
}

impl PhysicalRecord {
    fn proof(&self) -> PhysicalProof<'_> {
        match &self.proof {
            RetainedPhysicalProof::ExactOnly => PhysicalProof::ExactOnly,
            RetainedPhysicalProof::Shape(shape) => PhysicalProof::Shape(shape),
            RetainedPhysicalProof::Content(content) => PhysicalProof::Content(content),
            RetainedPhysicalProof::Composition(composition) => {
                PhysicalProof::Composition(composition)
            },
        }
    }
}

/// Choose the unique retained physical record to export. Any second distinct
/// allocation must be the exact, geometry-preserving Shape predecessor.
fn join_physical<'a>(
    left: (&'a Arc<AggregateDef>, PhysicalProof<'a>),
    right: (&'a Arc<AggregateDef>, PhysicalProof<'a>),
) -> Option<&'a Arc<AggregateDef>> {
    if Arc::ptr_eq(left.0, right.0) || left.1.closes(&right.1) {
        Some(left.0)
    } else if right.1.closes(&left.1) {
        Some(right.0)
    } else {
        None
    }
}

impl ExecutableBodyRecords {
    fn add(&mut self, record: &Arc<AggregateDef>, proof: Option<PhysicalProof<'_>>) {
        let entry = self
            .aggregates
            .entry(record.id)
            .or_insert_with(|| ExecutableBodyAggregate {
                nominal: Arc::clone(record),
                concrete: [None, None],
                nominal_conflict: false,
                concrete_conflict: false,
            });
        entry.nominal_conflict |=
            entry.nominal.key != record.key || entry.nominal.source != record.source;
        if let Some(proof) = proof {
            for slot in &mut entry.concrete {
                match slot {
                    Some(original) if Arc::ptr_eq(&original.definition, record) => {
                        if !original.proof().agrees(&proof) {
                            original.proof = RetainedPhysicalProof::ExactOnly;
                        }
                        return;
                    },
                    Some(_) => {},
                    None => {
                        *slot = Some(PhysicalRecord {
                            definition: Arc::clone(record),
                            proof: proof.retain(),
                        });
                        return;
                    },
                }
            }
            entry.concrete_conflict = true;
        }
    }
}

enum ImmutableRecordBacking<'a> {
    Source(&'a SemanticStoresImage),
    Construction(&'a SemanticConstructionImage),
    Projection(&'a SemanticDataProjection),
}

/// Demanded immutable data and its retained checking proof.
///
/// A nominal selection retains identity, not member availability. Its type and
/// value pins survive here without pulling unrelated aggregate bodies into the
/// executable data closure. This projection grants no executable authority.
#[derive(Clone)]
pub struct SemanticDataProjection {
    stores: SemanticStoresImage,
    receipt: SemanticInputReceipt,
    nominal_aggregates: BTreeMap<AggregateId, Arc<AggregateDef>>,
    concrete_aggregates: BTreeSet<AggregateId>,
}

impl std::fmt::Debug for SemanticDataProjection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SemanticDataProjection")
            .finish_non_exhaustive()
    }
}

impl SemanticDataProjection {
    /// Extend the issuing execution selection with immutable values without
    /// reconstructing its source facets from the narrowed output stores.
    pub fn extend_execution_values<'input>(
        &self,
        owner: &SemanticStoreOwner,
        values: impl IntoIterator<Item = &'input SemanticInputReceipt>,
    ) -> Result<(SemanticConstructionImage, SemanticInputReceipt), SemanticInputError> {
        let image = SemanticConstructionImage::from_sealed_execution_stores(&self.stores)?;
        if owner.owner_id() != image.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        // The execution cut retains its aggregate reads. Available helper values
        // and nominal shells are backing, not new observations by this reader.
        let (source_members, aggregates) = image.aggregate_pins.receipt_records();
        let prefix = SemanticInputReceipt {
            owner: image.owner,
            image_revision: Some(image.source.revision()),
            source_members,
            aggregates,
            types: Vec::new(),
            constants: Vec::new(),
            nominal_aggregates: Vec::new(),
        };
        image.authenticates(&prefix)?;
        image
            .seal_receipts_against(owner, Some(&prefix), values, false)
            .map(|(image, receipt, _)| (image, receipt))
    }

    /// Supply value records selected after emission to a transport reader. The
    /// original projection and its aggregate/layout decisions remain unchanged;
    /// the extra roots do not become proof of what the emitter observed.
    pub fn with_published_values(
        &self,
        owner: &SemanticStoreOwner,
        values: &SemanticInputReceipt,
    ) -> Result<Self, SemanticInputError> {
        let values = values.selected_values_only();
        let (image, _) = self.extend_execution_values(owner, [&values])?;
        let values = image
            .image_records()
            .selected_values(values.type_ids(), values.constant_ids())?;
        let mut transport = self.clone();
        transport.receipt.merge_selected(&values)?;
        // Preserve the actual projected records, not all the historical pins in
        // the receipt (nor all values now available in the owner's stores).
        let source = self.stores();
        let types = source
            .types()
            .iter()
            .map(|(id, _)| (id, source.types().get_shared(id).expect("projected type")))
            .chain(values.types.iter().cloned())
            .collect();
        let constants = source
            .constants()
            .interned_records()
            .map(|(id, v)| (id, Arc::clone(v)))
            .chain(values.constants.iter().cloned())
            .collect();
        let backing = Arc::make_mut(&mut transport.stores.stores);
        backing.types = TypeInterner::from_selected_records(types);
        backing.constants = ConstantInterner::from_selected_records(constants);
        transport.stores.construction = Some(Arc::new(image));
        Ok(transport)
    }

    /// Return value pins without the aggregate evidence retained separately by
    /// the checking receipt that authorized this projection.
    pub fn selected_values_receipt(&self) -> SemanticInputReceipt {
        self.receipt.selected_values_only()
    }

    pub(crate) fn from_reflection_records<'records>(
        source_receipts: impl IntoIterator<Item = &'records crate::SemanticTypeReceipt>,
        consumer_receipts: impl IntoIterator<Item = &'records SemanticInputReceipt>,
        required_constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<Self, SemanticInputError> {
        let source_receipts = source_receipts.into_iter().collect::<Vec<_>>();
        let Some(first) = source_receipts.first() else {
            return Err(SemanticInputError::DifferentImage);
        };
        let owner = first.owner_id();
        let universe = first.universe_id();
        let mut types = BTreeMap::new();
        let mut constants = BTreeMap::new();
        let mut aggregates = BTreeMap::new();
        let mut nominal = BTreeMap::<AggregateId, Arc<AggregateDef>>::new();
        let mut insert_types = |incoming: &[(TypeId, Arc<Type>)]| {
            for (id, record) in incoming {
                if types
                    .get(id)
                    .is_some_and(|previous| !Arc::ptr_eq(previous, record))
                {
                    return Err(SemanticInputError::ChangedType(*id));
                }
                types.insert(*id, Arc::clone(record));
            }
            Ok(())
        };
        let mut insert_constants = |incoming: &[(ConstId, Arc<ConstantValue>)]| {
            for (id, record) in incoming {
                if constants
                    .get(id)
                    .is_some_and(|previous| !Arc::ptr_eq(previous, record))
                {
                    return Err(SemanticInputError::ChangedConstant(*id));
                }
                constants.insert(*id, Arc::clone(record));
            }
            Ok(())
        };
        let mut insert_aggregates = |incoming: &[(AggregateId, Arc<AggregateDef>)]| {
            for (id, record) in incoming {
                if aggregates
                    .get(id)
                    .is_some_and(|previous| !Arc::ptr_eq(previous, record))
                {
                    return Err(SemanticInputError::ChangedAggregate(*id));
                }
                aggregates.insert(*id, Arc::clone(record));
            }
            Ok(())
        };
        for receipt in &source_receipts {
            if receipt.owner_id() != owner || receipt.universe_id() != universe {
                return Err(SemanticInputError::DifferentOwner);
            }
            insert_types(receipt.types())?;
            insert_constants(receipt.constants())?;
            insert_aggregates(receipt.aggregates())?;
            for (&id, record) in receipt.reflection_nominals() {
                let retained = nominal.entry(id).or_insert_with(|| Arc::clone(record));
                if retained.key != record.key || retained.source != record.source {
                    return Err(SemanticInputError::ChangedAggregateIdentity(id));
                }
            }
        }
        for receipt in consumer_receipts {
            if receipt.owner_id() != owner {
                return Err(SemanticInputError::DifferentOwner);
            }
            insert_types(&receipt.types)?;
            insert_constants(&receipt.constants)?;
            insert_aggregates(&receipt.aggregates)?;
        }
        drop(insert_constants);
        for id in required_constants {
            if !constants.contains_key(&id) {
                return Err(SemanticInputError::MissingConstant(id));
            }
        }
        drop(insert_types);
        drop(insert_aggregates);

        for (id, record) in &nominal {
            if aggregates.get(id).is_some_and(|physical| {
                physical.key != record.key || physical.source != record.source
            }) {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        let revision = jai_base::next_revision();
        let stores = SemanticSourceStores {
            types: TypeInterner::from_selected_records(types.clone()),
            constants: ConstantInterner::from_selected_records(constants.clone()),
            aggregates: AggregateStore::from_selected_records(
                aggregates.clone(),
                &AggregateStore::new(),
            ),
        };
        let mut image = SemanticStoresImage::from_builder(owner, universe, revision, stores);
        image.reflection_nominals = Arc::new(nominal);
        for receipt in &source_receipts {
            if !receipt.authenticates_stores(&image) {
                return Err(SemanticInputError::DifferentImage);
            }
        }
        let concrete_aggregates = aggregates.keys().copied().collect();
        let receipt = SemanticInputReceipt {
            owner,
            image_revision: Some(revision),
            types: types.into_iter().collect(),
            constants: constants.into_iter().collect(),
            aggregates: aggregates.into_iter().collect(),
            nominal_aggregates: image
                .reflection_nominals
                .iter()
                .map(|(&id, record)| (id, record.key.clone(), record.source))
                .collect(),
            source_members: SourceReads::default(),
        };
        Ok(Self {
            stores: image,
            receipt,
            nominal_aggregates: BTreeMap::new(),
            concrete_aggregates,
        })
    }

    pub fn into_stores(self) -> SemanticStoresImage {
        self.stores
    }

    /// The selected input proof together with projected data pins.
    pub fn receipt(&self) -> &SemanticInputReceipt {
        &self.receipt
    }

    /// Import reflection records into an executable without making a
    /// descriptive constructor a physical layout selection. The reflection
    /// graph retains the exact constructor facts independently of this receipt.
    pub(crate) fn reflection_executable_receipt<'receipt>(
        &self,
        source_receipts: impl IntoIterator<Item = (&'receipt SemanticTypeReceipt, bool)>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        let mut receipt = self.receipt.clone();
        let mut layout_roots = BTreeSet::new();
        for (source, concrete) in source_receipts {
            if concrete
                && let Ok(index) = source
                    .types()
                    .binary_search_by_key(&source.root_type(), |(id, _)| *id)
                && let Type::Aggregate { definition, .. } = source.types()[index].1.as_ref()
            {
                layout_roots.insert(*definition);
            }
            let prepared = super::source_members::prepare_source_reads(
                &receipt.source_members,
                source.reflection_content(),
            )?;
            receipt.source_members.extend(prepared.additions);
        }
        let mut nominals = receipt
            .nominal_aggregates
            .iter()
            .cloned()
            .map(|(id, key, source)| (id, (key, source)))
            .collect::<BTreeMap<_, _>>();
        receipt.aggregates.retain(|(id, record)| {
            // A descriptive record can already contain enum values without
            // establishing a runtime layout. Its whole record authenticates
            // the descriptor in the issuing graph, not in the executable.
            if !layout_roots.contains(id)
                || (record.source.is_some() && record.type_info_constructor_shape().is_some())
            {
                nominals.insert(*id, (record.key.clone(), record.source));
                false
            } else {
                // The exact committed writer, not a second independent whole
                // pin, transports the physical record into the checked image.
                receipt
                    .source_members
                    .get(&SourceReadKey::Content(*id))
                    .and_then(SourceRead::content_publication)
                    .is_none_or(|content| !content.retains_committed_record(record))
            }
        });
        receipt.nominal_aggregates = nominals
            .into_iter()
            .map(|(id, (key, source))| (id, key, source))
            .collect();
        Ok(receipt)
    }

    /// Aggregate member products demanded by this projection.
    ///
    /// Nominal checking proof and template-only reach do not demand members.
    pub fn concrete_aggregate_ids(&self) -> impl Iterator<Item = AggregateId> + '_ {
        self.concrete_aggregates.iter().copied()
    }

    pub fn stores(&self) -> &SemanticStoresImage {
        &self.stores
    }

    pub fn records(&self) -> SemanticImageRecords<'_> {
        SemanticImageRecords {
            backing: ImmutableRecordBacking::Projection(self),
            executable_bodies: None,
            require_source_layout: false,
        }
    }

    /// Bind the key only for the grant's exact physical output. A lexical
    /// publication retained as composition provenance is not that output.
    pub(super) fn bind_issued_representation(
        &mut self,
        grant: &ExecutionRepresentationGrant,
    ) -> Result<(), SemanticInputError> {
        let ty = grant.representation_type();
        let Type::Aggregate { definition, .. } = self
            .stores
            .types()
            .get(ty)
            .ok_or(SemanticInputError::MissingType(ty))?
        else {
            return Err(SemanticInputError::ChangedType(ty));
        };
        let definition = *definition;
        let records = self.stores.aggregates();
        let record = records
            .get(definition)
            .ok_or(SemanticInputError::MissingAggregate(definition))?;
        if !grant.publication().retains_committed_record(record) {
            return Err(SemanticInputError::ChangedAggregate(definition));
        }
        match records.find_key(&record.key) {
            Some(previous) if previous != definition => {
                return Err(SemanticInputError::ChangedAggregateIdentity(definition));
            },
            Some(_) => return Ok(()),
            None => {
                Arc::make_mut(&mut self.stores.stores)
                    .aggregates
                    .bind_issued_key(definition);
            },
        }
        Ok(())
    }
}

impl SemanticConstruction<'_> {
    /// Resume a completed selection on the construction that retains its
    /// backing. The child inherits the frozen reader's pins, not the root
    /// reader's current selections; it does not re-admit those observations.
    pub fn resume_selected_record_scope(
        &self,
        image: &SemanticConstructionImage,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticRecords<'static>, SemanticInputError> {
        image.authenticates(selected)?;
        let SemanticConstructionBacking::Image {
            source,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if !Arc::ptr_eq(source, &image.source) {
            return Err(SemanticInputError::DifferentImage);
        }
        {
            let facets = super::source_members::try_borrow_records(member_facets)?;
            for read in selected.source_members.values() {
                read.authenticate_image(source, &facets)?;
            }
        }
        let scope = self.record_scope()?;
        for (id, expected) in &selected.types {
            if scope
                .type_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &selected.constants {
            if scope
                .constant_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        let mut aggregate_pins: AggregateReadPins = selected.aggregates.iter().cloned().collect();
        aggregate_pins.source = selected.source_members.clone();
        *super::source_members::try_borrow_records(&scope.aggregates)? = aggregate_pins;
        Ok(scope)
    }

    /// Freeze the retained source and admitted helpers with this completion's
    /// selected aggregate revisions.
    pub fn freeze_selected(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticConstructionImage, SemanticInputError> {
        if selected.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let SemanticConstructionBacking::Image { owner, source, .. } = &self.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        if selected.image_revision != Some(source.revision()) {
            return Err(SemanticInputError::DifferentImage);
        }
        // Independent checking scopes need not pin the root scope's revision.
        // Seal their exact pins without cloning the root ones just to overwrite them.
        let mut pins: AggregateReadPins = selected.aggregates.iter().cloned().collect();
        pins.source = selected.source_members.clone();
        let mut image = self.freeze_backing(Some(pins))?;
        let nominal_shells = &mut image.nominal_shells;
        for (id, key, aggregate_source) in &selected.nominal_aggregates {
            let record = image
                .source
                .aggregates()
                .get(*id)
                .cloned()
                .or_else(|| nominal_shells.get(id).cloned())
                .or_else(|| owner.current_aggregate(*id))
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if &record.key != key || record.source != *aggregate_source {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
            nominal_shells.insert_missing(*id, &record);
        }
        let records = image.image_records();
        for (id, expected) in &selected.types {
            let actual = records
                .type_record(*id)
                .ok_or(SemanticInputError::MissingType(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &selected.constants {
            let actual = records
                .constant_record(*id)
                .ok_or(SemanticInputError::MissingConstant(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        for read in image.aggregate_pins.source.values() {
            read.authenticate_image(&image.source, &image.member_facets)?;
        }
        Ok(image)
    }
}

impl SemanticStoresImage {
    pub fn image_records(&self) -> SemanticImageRecords<'_> {
        SemanticImageRecords {
            backing: ImmutableRecordBacking::Source(self),
            executable_bodies: None,
            require_source_layout: false,
        }
    }
}

fn projection_member_product<T>(
    aggregate: AggregateId,
    product: Result<T, crate::MemberProductUnavailable>,
) -> Result<Option<T>, SemanticInputError> {
    match product {
        Ok(product) => Ok(Some(product)),
        Err(crate::MemberProductUnavailable::WrongKind) => Ok(None),
        Err(error @ crate::MemberProductUnavailable::Pending) => {
            Err(SemanticInputError::MemberProductUnavailable { aggregate, error })
        },
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum AggregateReach {
    Template,
    Concrete,
}

/// A joined entry frame and its exact lexical Content predecessor, if projected.
/// The image and receipt remain paired while admitting body inputs.
#[derive(Debug)]
pub struct JoinedEmittedFrameInputs {
    image: SemanticConstructionImage,
    receipt: SemanticInputReceipt,
    aggregate: AggregateId,
    predecessor: Option<PublishedSourceMembers>,
}

impl JoinedEmittedFrameInputs {
    /// Whether this exact emitted record already owns the physical demand.
    /// This does not make claims about other readers' lexical records.
    pub fn covers_emitted_record(&self, record: &AggregateDef) -> bool {
        self.aggregate == record.id
            && record.source_complete
            && self
                .image
                .member_facets
                .completed_composition(record.id)
                .is_some_and(|proof| {
                    std::ptr::eq(proof.definition().as_ref(), record)
                        && self.receipt.aggregates.iter().any(|(id, pin)| {
                            *id == record.id && Arc::ptr_eq(pin, proof.definition())
                        })
                })
    }

    /// Detect receipts whose frame-specific source reads require image authentication.
    pub fn needs_body_authentication(&self, receipt: &SemanticInputReceipt) -> bool {
        receipt.contains_source_content(self.aggregate)
            || frame_facets(&receipt.source_members, self.aggregate)
                .next()
                .is_some()
    }

    /// The execution image and receipt authenticated by this join.
    pub fn selection(&self) -> (&SemanticConstructionImage, &SemanticInputReceipt) {
        (&self.image, &self.receipt)
    }

    /// Admit ordinary entry inputs without changing the physical frame or its predecessor.
    pub fn admit_entry_inputs<'input>(
        &mut self,
        owner: &SemanticStoreOwner,
        inputs: impl IntoIterator<Item = &'input SemanticInputReceipt>,
    ) -> Result<(), SemanticInputError> {
        let (image, receipt) = self
            .image
            .extend_selected(owner, &self.receipt, [], inputs)?;
        self.image = image;
        self.receipt = receipt;
        Ok(())
    }

    /// Finish a join that will not admit additional body inputs.
    pub fn into_selection(self) -> (SemanticConstructionImage, SemanticInputReceipt) {
        (self.image, self.receipt)
    }

    /// Check the retained frame selection for diagnostic attribution.
    pub fn authenticates(&self) -> Result<(), SemanticInputError> {
        self.image.authenticates(&self.receipt)
    }

    /// Authenticate each projected body in its own image before transporting
    /// its exact frame predecessor; other body reads retain normal admission.
    pub fn extend_bodies<'input>(
        &self,
        owner: &SemanticStoreOwner,
        bodies: impl IntoIterator<
            Item = (
                &'input SemanticConstructionImage,
                &'input SemanticInputReceipt,
            ),
        >,
    ) -> Result<(SemanticConstructionImage, SemanticInputReceipt), SemanticInputError> {
        self.extend_executable_inputs(
            owner,
            bodies
                .into_iter()
                .map(|(image, receipt)| (Some(image), receipt)),
        )
    }

    /// Admit projected body reads and ordinary inputs in one selection. An
    /// input with no authenticating image is admitted normally, never projected.
    pub fn extend_executable_inputs<'input>(
        &self,
        owner: &SemanticStoreOwner,
        inputs: impl IntoIterator<
            Item = (
                Option<&'input SemanticConstructionImage>,
                &'input SemanticInputReceipt,
            ),
        >,
    ) -> Result<(SemanticConstructionImage, SemanticInputReceipt), SemanticInputError> {
        self.image.extend_selected_emitted_frame_bodies(
            owner,
            &self.receipt,
            self.aggregate,
            self.predecessor.as_ref(),
            inputs,
        )
    }
}

fn project_frame_content(
    receipt: &SemanticInputReceipt,
    completed: &CompletedMemberComposition,
    content: &PublishedSourceMembers,
) -> SemanticInputReceipt {
    use super::source_members::{SourceRead, SourceReadKey};
    let mut projected = receipt.clone();
    projected.project_layout_predecessor(completed);
    let key = SourceReadKey::SelectedShape(completed.definition().id);
    // A body can retain the lexical Content and the checked Shape that
    // produced the physical frame. Neither is a second physical selection.
    if matches!(projected.source_members.get(&key),
        Some(SourceRead::SelectedShape(shape)) if completed.completes(shape) || content.closes_shape(shape))
    {
        projected.source_members.remove(&key);
    }
    projected
}

/// Source reads of the frame's checking facets, rather than whole records.
fn frame_facets(
    reads: &SourceReads,
    id: AggregateId,
) -> impl Iterator<
    Item = (
        &super::source_members::SourceReadKey,
        &super::source_members::SourceRead,
    ),
> {
    use super::source_members::SourceReadKey;
    [SourceReadKey::SelectedShape(id), SourceReadKey::SelectedNamespace(id)]
        .into_iter()
        .filter_map(move |key| reads.get_key_value(&key))
        .chain(reads.range(SourceReadKey::SelectedMemberType(id, None)..)
            .take_while(move |(key, _)| matches!(key, SourceReadKey::SelectedMemberType(aggregate, _) if *aggregate == id)))
}

/// Whether this exact facet belongs to one of the writer's two lineage levels.
fn writer_frame_facet(
    completed: &CompletedMemberComposition,
    key: &super::source_members::SourceReadKey,
    read: &super::source_members::SourceRead,
) -> bool {
    use super::source_members::SourceRead;
    match read {
        SourceRead::SelectedShape(shape) => {
            completed.completes(shape) || completed.retains_lexical_shape(shape)
        },
        SourceRead::SelectedNamespace(namespace) => completed
            .lineage_shapes()
            .any(|shape| shape.uses_namespace(namespace)),
        SourceRead::SelectedMemberType(_) => completed.lineage_shapes().any(|shape| {
            shape.selected_inputs().iter().any(|inputs| {
                inputs
                    .source_members
                    .get(key)
                    .is_some_and(|selected| selected.same_facet(read))
            })
        }),
        _ => false,
    }
}

/// Dependency inputs projected once per join, even when several facets share their issuer.
#[derive(Default)]
pub(super) struct FrameFacetDependencies {
    seen: BTreeSet<*const SemanticInputReceipt>,
    pub(super) receipts: Vec<SemanticInputReceipt>,
}

impl FrameFacetDependencies {
    /// Preserve what the lexical publication read when projecting it onto the physical frame.
    fn retain_content_inputs(
        &mut self,
        completed: &CompletedMemberComposition,
        content: &PublishedSourceMembers,
    ) {
        let required = content.selected_inputs();
        let projected = project_frame_facets(required, completed, self);
        self.receipts.push(project_frame_content(
            projected.as_ref().unwrap_or(required),
            completed,
            content,
        ));
    }
}

pub(super) fn project_frame_facets(
    receipt: &SemanticInputReceipt,
    completed: &CompletedMemberComposition,
    dependencies: &mut FrameFacetDependencies,
) -> Option<SemanticInputReceipt> {
    use super::source_members::SourceRead;
    let id = completed.definition().id;
    let mut projected = None;
    for (key, read) in frame_facets(&receipt.source_members, id) {
        if !writer_frame_facet(completed, key, read) {
            continue;
        }
        projected
            .get_or_insert_with(|| receipt.clone())
            .source_members
            .remove(key);
        let (required, selected) = match read {
            SourceRead::SelectedShape(shape) => (shape.required_inputs(), shape.selected_inputs()),
            SourceRead::SelectedNamespace(namespace) => {
                (namespace.required_inputs(), namespace.selected_inputs())
            },
            SourceRead::SelectedMemberType(member) => {
                (member.required_inputs(), member.selected_inputs())
            },
            _ => unreachable!("only frame facets are projected"),
        };
        // The issued facet owns these earlier inputs even when the caller's
        // top-level receipt did not itself record any of them.
        for input in std::iter::once(required).chain(selected) {
            if !dependencies.seen.insert(std::ptr::from_ref(input)) {
                continue;
            }
            let mut input = project_frame_facets(input, completed, dependencies)
                .unwrap_or_else(|| input.clone());
            input.project_layout_predecessor(completed);
            dependencies.receipts.push(input);
        }
    }
    projected
}

impl SemanticConstructionImage {
    /// Resume a private check with this seal's construction and reader as a
    /// pair. The lexical owner can have a different construction image;
    /// resumption does not transfer or reselect the old physical observations.
    pub fn resume_construction(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
    ) -> Result<(SemanticConstruction<'static>, SemanticRecords<'static>), SemanticInputError> {
        let construction = self.fork_for_construction(owner)?;
        let records = construction.resume_selected_record_scope(self, selected)?;
        Ok((construction, records))
    }

    /// Recover the construction used to seal these stores and retain their
    /// selected nominal sidecar for the VM's semantic operations and returns.
    pub fn from_sealed_execution_stores(
        stores: &SemanticStoresImage,
    ) -> Result<Self, SemanticInputError> {
        let mut image = stores
            .construction
            .as_deref()
            .cloned()
            .ok_or(SemanticInputError::NotImageConstruction)?;
        if image.owner != stores.owner || image.source.revision() != stores.revision() {
            return Err(SemanticInputError::DifferentImage);
        }
        for (&id, record) in stores.reflection_nominals.iter() {
            if image
                .image_records()
                .aggregate_identity(id)
                .is_some_and(|(key, source)| key != record.key || source != record.source)
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(id));
            }
            image.nominal_shells.insert_missing(id, record);
        }
        Ok(image)
    }

    /// Close the value records referenced by an authenticated selection before
    /// it leaves this image. A whole aggregate can name defaults and associated
    /// values that were available in its sender's base but were not direct
    /// reads. Nominal, Shape, and Namespace reads do not grant those values.
    pub fn transfer_value_inputs(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        let (types, constants) = self.transfer_value_roots(selected)?;
        self.image_records().selected_values(types, constants)
    }

    fn transfer_value_roots(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<(BTreeSet<TypeId>, BTreeSet<ConstId>), SemanticInputError> {
        self.authenticates(selected)?;
        let records = self.image_records();
        let mut types: BTreeSet<_> = selected.type_ids().collect();
        let mut constants: BTreeSet<_> = selected.constant_ids().collect();
        for definition in selected.selected_whole_aggregate_records(&records)? {
            definition.visit_metadata_inputs(|reference| match reference {
                crate::ConstantReference::Type(ty) => {
                    types.insert(ty);
                },
                crate::ConstantReference::Constant(value) => {
                    constants.insert(value);
                },
            });
        }
        Ok((types, constants))
    }

    /// Retain the original receipt, carrying its immutable value closure to
    /// the destination. This grants no additional aggregate selection.
    pub fn transferable_inputs(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        let mut transfer = selected.clone();
        transfer.merge_selected(&self.transfer_value_inputs(selected)?)?;
        Ok(transfer)
    }

    /// Extend a frozen selection with newly demanded roots and receipts.
    /// The original reads are authenticated by this image and stay in its
    /// scope; extending the image does not select them again as current.
    pub fn extend_selected<'input>(
        &self,
        owner: &SemanticStoreOwner,
        original: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        inputs: impl IntoIterator<Item = &'input SemanticInputReceipt>,
    ) -> Result<(Self, SemanticInputReceipt), SemanticInputError> {
        self.extend_selected_inner(owner, original, types, inputs, false)
            .map(|(image, receipt, _)| (image, receipt))
    }

    /// Extend the image and separately return the actual accepted root/child
    /// reads. The retained validation prefix is not an observation.
    pub fn extend_selected_observing<'input>(
        &self,
        owner: &SemanticStoreOwner,
        original: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        inputs: impl IntoIterator<Item = &'input SemanticInputReceipt>,
    ) -> Result<(Self, SemanticInputReceipt, Option<SemanticInputReceipt>), SemanticInputError>
    {
        self.extend_selected_inner(owner, original, types, inputs, true)
    }

    fn extend_selected_inner<'input>(
        &self,
        owner: &SemanticStoreOwner,
        original: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        inputs: impl IntoIterator<Item = &'input SemanticInputReceipt>,
        observe: bool,
    ) -> Result<(Self, SemanticInputReceipt, Option<SemanticInputReceipt>), SemanticInputError>
    {
        if self.owner != owner.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        self.authenticates(original)
            .inspect_err(unit_output_join_refusal)?;
        let mut types = types.into_iter().peekable();
        let mut inputs = inputs.into_iter().peekable();
        if types.peek().is_none() && inputs.peek().is_none() {
            return Ok((self.clone(), original.clone(), None));
        }
        let roots = self
            .image_records()
            .selected_nominal_types(types)
            .inspect_err(unit_output_join_refusal)?;
        let mut new = vec![&roots];
        for input in inputs {
            new.push(input);
        }
        self.seal_receipts_against(owner, Some(original), new.iter().copied(), observe)
            .inspect_err(unit_output_join_refusal)
    }

    /// Seal an emitted frame with its independently authenticated lexical reads.
    /// A separate frame image owns the physical layout; lexical evidence must
    /// admit against it without replacing any selected record.
    pub fn join_emitted_frame_inputs(
        &self,
        owner: &SemanticStoreOwner,
        lexical: &SemanticInputReceipt,
        frame: &Self,
        emitted: &SemanticInputReceipt,
        aggregate: AggregateId,
    ) -> Result<JoinedEmittedFrameInputs, SemanticInputError> {
        use super::source_members::SourceReadKey;

        let same_backing = Arc::ptr_eq(&self.source, &frame.source);
        let composition = frame.member_facets.completed_composition(aggregate);
        if same_backing && composition.is_none() {
            let (image, receipt) = self.extend_selected(owner, lexical, [], [emitted])?;
            return Ok(JoinedEmittedFrameInputs {
                image,
                receipt,
                aggregate,
                predecessor: None,
            });
        }
        if self.owner != owner.owner_id()
            || frame.owner != self.owner
            || self.source.universe_id() != frame.source.universe_id()
        {
            return Err(SemanticInputError::DifferentOwner);
        }
        self.authenticates(lexical)?;
        frame.authenticates(emitted)?;
        let completed = frame
            .member_facets
            .completed_composition(aggregate)
            .ok_or(SemanticInputError::ChangedAggregate(aggregate))?;
        let definition = completed.definition();
        if !emitted
            .aggregates
            .iter()
            .any(|(id, record)| *id == aggregate && Arc::ptr_eq(record, definition))
            || lexical
                .aggregates
                .iter()
                .any(|(id, record)| *id == aggregate && !Arc::ptr_eq(record, definition))
            || self
                .aggregate_pins
                .get(&aggregate)
                .is_some_and(|pin| !Arc::ptr_eq(pin, definition))
        {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }

        let key = SourceReadKey::Content(aggregate);
        let predecessor = lexical.source_members.get(&key).filter(|read| {
            read.content_publication().is_some_and(|content| {
                !Arc::ptr_eq(content.definition(), definition)
                    && completed.retains_lexical_content(content)
            }) && self
                .aggregate_pins
                .source
                .get(&key)
                .is_some_and(|pin| pin.same_facet(read))
        });
        if self
            .aggregate_pins
            .source
            .conflicts_with_completed_record_except_content(definition, predecessor)
            || lexical
                .source_members
                .conflicts_with_completed_record_except_content(definition, predecessor)
        {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        if frame_facets(&self.aggregate_pins.source, aggregate)
            .chain(frame_facets(&lexical.source_members, aggregate))
            .any(|(key, read)| !writer_frame_facet(completed, key, read))
            || self
                .member_facets
                .selected_shape(aggregate)
                .is_some_and(|shape| {
                    !completed.completes(shape) && !completed.retains_lexical_shape(shape)
                })
        {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        let content = predecessor.and_then(|read| read.content_publication());
        let mut dependencies = FrameFacetDependencies::default();
        let lexical = project_frame_facets(lexical, completed, &mut dependencies)
            .unwrap_or_else(|| lexical.clone());
        let lexical = if let Some(content) = content {
            dependencies.retain_content_inputs(completed, content);
            project_frame_content(&lexical, completed, content)
        } else {
            lexical
        };
        let (image, receipt) = if same_backing
            && content.is_none()
            && self
                .member_facets
                .completed_composition(aggregate)
                .is_some_and(|installed| {
                    Arc::ptr_eq(installed.definition(), definition)
                        && installed.completes(completed.shape())
                }) {
            // Reuse the authenticated lexical backing when the exact frame is already installed.
            let mut receiver = self.clone();
            let projected_keys = frame_facets(&receiver.aggregate_pins.source, aggregate)
                .map(|(key, _)| *key)
                .collect::<Vec<_>>();
            for key in projected_keys {
                receiver.aggregate_pins.source.remove(&key);
            }
            let mut retained = lexical;
            let mut image_pins = retained.clone();
            image_pins.source_members = receiver.aggregate_pins.source.clone();
            retained.merge_selected(&image_pins)?;
            let projected_emitted = project_frame_facets(emitted, completed, &mut dependencies);
            receiver.extend_selected(
                owner,
                &retained,
                [],
                std::iter::once(projected_emitted.as_ref().unwrap_or(emitted))
                    .chain(dependencies.receipts.iter()),
            )?
        } else {
            frame.extend_selected(
                owner,
                emitted,
                [],
                std::iter::once(&lexical).chain(dependencies.receipts.iter()),
            )?
        };
        Ok(JoinedEmittedFrameInputs {
            image,
            receipt,
            aggregate,
            predecessor: content.cloned(),
        })
    }

    /// Admit body receipts into the entry image after its emitted frame was
    /// joined. The exact Shape completed by that frame remains evidence of
    /// the body's lexical selection, not a second physical record selection.
    fn extend_selected_emitted_frame_bodies<'input>(
        &self,
        owner: &SemanticStoreOwner,
        original: &SemanticInputReceipt,
        aggregate: AggregateId,
        predecessor: Option<&PublishedSourceMembers>,
        bodies: impl IntoIterator<Item = (Option<&'input Self>, &'input SemanticInputReceipt)>,
    ) -> Result<(Self, SemanticInputReceipt), SemanticInputError> {
        use std::borrow::Cow;

        use super::source_members::SourceReadKey;

        let composition = self
            .member_facets
            .completed_composition(aggregate)
            .filter(|completed| {
                self.aggregate_pins
                    .get(&aggregate)
                    .is_some_and(|pin| Arc::ptr_eq(pin, completed.definition()))
                    && original.aggregates.iter().any(|(id, pin)| {
                        *id == aggregate && Arc::ptr_eq(pin, completed.definition())
                    })
            });
        let content_key = SourceReadKey::Content(aggregate);
        let mut selected = Vec::new();
        let mut dependencies = FrameFacetDependencies::default();
        // A callee or a transitive content read can be the first to select the lexical frame.
        let mut admitted_content = predecessor.cloned();
        for (image, receipt) in bodies {
            let Some(image) = image else {
                selected.push(Cow::Borrowed(receipt));
                continue;
            };
            let content = receipt.source_members.get(&content_key);
            if let (Some(completed), Some(read)) = (composition, content)
                && let Some(publication) = read.content_publication()
                && completed.retains_lexical_content(publication)
                && admitted_content
                    .as_ref()
                    .is_none_or(|prior| publication.same_publication(prior))
            {
                image.authenticates(receipt)?;
                let definition = completed.definition();
                if image
                    .aggregate_pins
                    .get(&aggregate)
                    .is_some_and(|pin| !Arc::ptr_eq(pin, definition))
                    || receipt
                        .aggregates
                        .iter()
                        .any(|(id, pin)| *id == aggregate && !Arc::ptr_eq(pin, definition))
                    || image
                        .aggregate_pins
                        .source
                        .conflicts_with_completed_record_except_content(definition, Some(read))
                    || receipt
                        .source_members
                        .conflicts_with_completed_record_except_content(definition, Some(read))
                {
                    return Err(SemanticInputError::ChangedAggregate(aggregate));
                }
                if admitted_content.is_none() {
                    dependencies.retain_content_inputs(completed, publication);
                    admitted_content = Some(publication.clone());
                }
                let projected = project_frame_facets(receipt, completed, &mut dependencies);
                selected.push(Cow::Owned(project_frame_content(
                    projected.as_ref().unwrap_or(receipt),
                    completed,
                    publication,
                )));
            } else if let Some(projected) = composition
                .and_then(|proof| project_frame_facets(receipt, proof, &mut dependencies))
            {
                // The receiving extension will not see these lexical reads.
                image.authenticates(receipt)?;
                selected.push(Cow::Owned(projected));
            } else {
                selected.push(Cow::Borrowed(receipt));
            }
        }
        self.extend_selected(
            owner,
            original,
            [],
            selected
                .iter()
                .map(Cow::as_ref)
                .chain(dependencies.receipts.iter()),
        )
    }

    /// Extend a frozen selection with the layout used by a producer. Transfer
    /// a completed composition and its issued Shape only within the same
    /// source image and without replacing an independent record selection.
    pub fn extend_selected_layout(
        &self,
        owner: &SemanticStoreOwner,
        original: &SemanticInputReceipt,
        producer: &SemanticConstructionImage,
        selected: &SemanticInputReceipt,
        aggregate: AggregateId,
    ) -> Result<(Self, SemanticInputReceipt), SemanticInputError> {
        producer.authenticates(selected)?;
        let Some(completed) = producer.member_facets.completed_composition(aggregate) else {
            return self.extend_selected(owner, original, [], [selected]);
        };
        if self.owner != owner.owner_id() || self.owner != producer.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !Arc::ptr_eq(&self.source, &producer.source) {
            return Err(SemanticInputError::DifferentImage);
        }
        self.authenticates(original)?;
        if !selected
            .aggregates
            .iter()
            .any(|(id, record)| *id == aggregate && Arc::ptr_eq(record, completed.definition()))
            || self
                .aggregate_pins
                .conflicts_with_completed_record(completed.definition())
        {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }

        let construction = self.fork_for_construction(owner)?;
        let mut retained = original.clone();
        if let Some(installed) = self.member_facets.completed_composition(aggregate) {
            // A source snapshot may already own this exact completed layout.
            // Its lexical Shape is provenance, not a fresh record selection.
            if !Arc::ptr_eq(installed.definition(), completed.definition())
                || !installed.completes(completed.shape())
                || !self
                    .image_records()
                    .aggregate_record(aggregate)
                    .is_some_and(|record| Arc::ptr_eq(&record, installed.definition()))
            {
                return Err(SemanticInputError::ChangedAggregate(aggregate));
            }
        } else {
            if !self
                .member_facets
                .selected_shape(aggregate)
                .is_some_and(|shape| completed.completes(shape))
            {
                let mut dependencies =
                    construction.admit_selected_member_shape(completed.shape())?;
                dependencies.project_layout_predecessor(completed);
                retained.merge_selected(&dependencies)?;
            }
            construction.admit_completed_composition(completed)?;
        }
        let records = construction.records();
        // Read the completed record through the receiving scope. This pins the
        // composition without selecting its lexical predecessor as new input.
        records
            .aggregate_record(aggregate)
            .ok_or(SemanticInputError::ChangedAggregate(aggregate))?;
        retained.merge_selected(&records.input_receipt())?;

        // The composition retains its exact Shape and the Namespace that
        // issued it. Neither is a second physical selection of this layout.
        use super::source_members::{SourceRead, SourceReadKey};
        let paired = [
            SourceReadKey::SelectedShape(aggregate),
            SourceReadKey::SelectedNamespace(aggregate),
        ]
        .into_iter()
        .filter(|key| match selected.source_members.get(key) {
            Some(SourceRead::SelectedShape(shape)) => completed.completes(shape),
            Some(SourceRead::SelectedNamespace(namespace)) => {
                completed.shape().uses_namespace(namespace)
            },
            _ => false,
        });
        // Member-type evidence carried by this exact Shape is provenance,
        // not another request to reconstruct its lexical Namespace record.
        let paired = paired.chain(selected.source_members.iter().filter_map(|(key, read)| {
            let SourceRead::SelectedMemberType(member) = read else {
                return None;
            };
            (member.namespace().definition().id == aggregate
                && completed.shape().selected_inputs().iter().any(|inputs| {
                    inputs
                        .source_members
                        .get(key)
                        .is_some_and(|retained| retained.same_facet(read))
                }))
            .then_some(*key)
        }));
        let mut paired = paired.peekable();
        if paired.peek().is_some() {
            let mut remaining = selected.clone();
            for key in paired {
                remaining.source_members.remove(&key);
            }
            return Self::extend_in_construction(&construction, &retained, [&remaining]);
        }
        Self::extend_in_construction(&construction, &retained, [selected])
    }

    fn extend_in_construction<'input>(
        construction: &SemanticConstruction<'_>,
        original: &SemanticInputReceipt,
        inputs: impl IntoIterator<Item = &'input SemanticInputReceipt>,
    ) -> Result<(Self, SemanticInputReceipt), SemanticInputError> {
        Self::extend_in_construction_with_observation(construction, original, inputs, false, None)
            .map(|(image, receipt, _)| (image, receipt))
    }

    fn extend_in_construction_with_observation<'input>(
        construction: &SemanticConstruction<'_>,
        original: &SemanticInputReceipt,
        inputs: impl IntoIterator<Item = &'input SemanticInputReceipt>,
        observe: bool,
        authenticated_image_prefix: Option<&SemanticInputReceipt>,
    ) -> Result<(Self, SemanticInputReceipt, Option<SemanticInputReceipt>), SemanticInputError>
    {
        let admitted = construction
            .prepare_frozen_extension(original, inputs)
            .inspect_err(unit_output_join_refusal)?;
        let mut receipt = original.clone();
        receipt
            .merge_selected(admitted.receipt())
            .inspect_err(unit_output_join_refusal)?;
        let image = admitted
            .freeze_with_authenticated_baseline(&receipt, authenticated_image_prefix)
            .inspect_err(unit_output_join_refusal)?;
        let observed = observe
            .then(|| admitted.observed_receipt())
            .transpose()
            .inspect_err(unit_output_join_refusal)?;
        Ok((image, receipt, observed))
    }

    /// Prepare reflection over the completed composition without changing the
    /// checking image that selected its lexical predecessor.
    pub fn fork_for_composed_reflection(
        &self,
        owner: &SemanticStoreOwner,
        original: &SemanticInputReceipt,
        completed: &crate::CompletedMemberComposition,
    ) -> Result<SemanticConstruction<'static>, SemanticInputError> {
        self.authenticates(original)?;
        let mut selected = original.clone();
        selected.project_layout_predecessor(completed);
        let mut image = self.clone();
        image.aggregate_pins = selected.aggregates.iter().cloned().collect();
        image.aggregate_pins.source = selected.source_members.clone();
        let definition = completed.definition();
        let id = definition.id;
        use super::source_members::{SourceRead, SourceReadKey};
        if completed.shape().owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let installed = image.member_facets.completed_composition(id);
        let original_matches = self
            .image_records()
            .aggregate_record(id)
            .is_some_and(|record| {
                self.authenticates_composed_reflection(completed, &record, definition)
            });
        if installed.is_some_and(|proof| {
            !Arc::ptr_eq(proof.definition(), definition) || !proof.completes(completed.shape())
        }) || (installed.is_none() && !original_matches)
            || image
                .aggregate_pins
                .conflicts_with_completed_record(definition)
            || matches!(selected.source_members.get(&SourceReadKey::SelectedShape(id)),
                Some(SourceRead::SelectedShape(shape)) if !completed.completes(shape)
                    && !completed.retains_lexical_record(shape.definition()))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        Arc::make_mut(&mut image.member_facets).insert_completed_composition(completed.clone());
        image.fork_for_construction(owner)
    }

    /// Authenticate the lexical record through the exact frozen selection,
    /// including a committed Content publication that closed its source Shape.
    pub fn authenticates_composed_reflection(
        &self,
        completed: &crate::CompletedMemberComposition,
        original: &Arc<AggregateDef>,
        reflected: &Arc<AggregateDef>,
    ) -> bool {
        use super::source_members::{SourceRead, SourceReadKey};
        Arc::ptr_eq(completed.definition(), reflected)
            && completed.shape().owner_id() == self.owner
            && (completed.retains_lexical_record(original)
                || self
                    .aggregate_pins
                    .source
                    .get(&SourceReadKey::Content(original.id))
                    .is_some_and(|read| {
                        matches!(read, SourceRead::Content(content)
                        if Arc::ptr_eq(content.definition(), original)
                            && completed.retains_lexical_content(content.publication())
                            && read.authenticate_image(&self.source, &self.member_facets).is_ok())
                    }))
    }

    /// Resume data construction from this retained input, preserving its helper
    /// values and aggregate selections rather than recapturing the live owner.
    pub fn fork_for_construction(
        &self,
        owner: &SemanticStoreOwner,
    ) -> Result<SemanticConstruction<'static>, SemanticInputError> {
        if owner.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        Ok(owner.construction_with_selections(
            Arc::clone(&self.source),
            self.member_facets.as_ref().clone(),
            self.helper_types.clone(),
            self.helper_constants.clone(),
            self.nominal_shells.clone(),
            self.aggregate_pins.clone(),
        ))
    }

    /// Retain the checking proof and project demanded immutable data, including
    /// value helpers emitted by lowering in their issuing store owner.
    ///
    /// Checking's value and nominal selections do not demand aggregate members.
    /// Only the data roots and selected full aggregate products expand their
    /// content. Aggregate data comes from this construction, never the live owner.
    /// Executable admission additionally requires `project_execution_data` and
    /// its issued representation grants.
    pub fn project_value_data(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticDataProjection, SemanticInputError> {
        self.project_data_with_representation_edges(
            owner,
            selected,
            types,
            constants,
            None,
            None,
            false,
            &|_| Ok(None),
        )
    }

    /// Project a placed value without turning its exact Shape read into an
    /// independent whole-record obligation. The projected stores still retain
    /// the physical record used for the value's layout.
    pub fn project_placed_value_data(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticDataProjection, SemanticInputError> {
        let types: BTreeSet<_> = types.into_iter().collect();
        let mut projection = self.project_data_with_representation_edges(
            owner,
            selected,
            types.iter().copied(),
            constants,
            None,
            Some((types.clone(), BTreeSet::new())),
            true,
            &|_| Ok(None),
        )?;
        use super::source_members::{SourceRead, SourceReadKey};
        projection.receipt.aggregates.retain(|(id, record)| {
            selected.aggregates.binary_search_by_key(id, |(key, _)| *key).is_ok()
                || !matches!(selected.source_members.get(&SourceReadKey::SelectedShape(*id)),
                    Some(SourceRead::SelectedShape(shape)) if Arc::ptr_eq(shape.definition(), record))
        });
        Ok(projection)
    }

    /// Select only the backing needed to address existing storage. When a
    /// caller already owns the exact Shape closed by the placement writer,
    /// its own Shape supplies that layout; the writer's defaults are not an
    /// independent input. All other physical pins still require exact admission.
    pub fn placed_storage_inputs(
        &self,
        owner: &SemanticStoreOwner,
        storage: TypeId,
        caller: &SemanticInputReceipt,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        if caller.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let empty = self.image_records().selected_values([], [])?;
        let placed = self.project_placed_value_data(owner, &empty, [storage], [])?;
        let mut receipt = placed.receipt;
        receipt.aggregates.retain(|(id, record)| {
            let Some(shape) = caller.observed_member_shape(*id) else {
                return true;
            };
            !placed.concrete_aggregates.contains(id)
                || caller
                    .aggregates
                    .binary_search_by_key(id, |(key, _)| *key)
                    .is_ok_and(|index| {
                        !Arc::ptr_eq(&caller.aggregates[index].1, shape.definition())
                    })
                || caller
                    .source_members
                    .conflicts_with_completed_record(shape.definition())
                || !PhysicalProof::for_executable_record(Some(self), record)
                    .closes(&PhysicalProof::Shape(shape))
        });
        // A retained whole record carries its metadata edges across images.
        // Close only the pins that remain after discharging caller-owned Shapes.
        // An older Body image also needs the identities named by those values
        // (e.g. a pointer field's pointee), not the pointees' physical records.
        let (types, constants) = self.transfer_value_roots(&receipt)?;
        receipt.merge_selected(
            &self
                .image_records()
                .selected_nominal_values(types, constants)?,
        )?;
        Ok(receipt)
    }

    /// Project emitted values and only the layouts required by the emitted body.
    /// Indirect types keep their pointees and elements nominal unless demanded
    /// as separate inline roots (such as indexing) or descriptive roots.
    pub fn project_emitted_body_data(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        inline: BTreeSet<TypeId>,
        descriptive: BTreeSet<TypeId>,
    ) -> Result<SemanticDataProjection, SemanticInputError> {
        self.project_data_with_representation_edges(
            owner,
            selected,
            types,
            constants,
            None,
            Some((inline, descriptive)),
            false,
            &|_| Ok(None),
        )
    }

    pub(super) fn project_data_with_representation_edges<E: From<SemanticInputError>>(
        &self,
        owner: &SemanticStoreOwner,
        selected: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        bodies: Option<&SemanticImageRecords<'_>>,
        emitted: Option<(BTreeSet<TypeId>, BTreeSet<TypeId>)>,
        placed_only: bool,
        representation: &impl Fn(crate::PrimitiveType) -> Result<Option<TypeId>, E>,
    ) -> Result<SemanticDataProjection, E> {
        if owner.owner_id() != self.owner {
            return Err(SemanticInputError::DifferentOwner.into());
        }
        self.authenticates(selected)?;
        let records = match bodies {
            Some(bodies) => self.image_records().with_body_records_from(bodies)?,
            None => self.image_records(),
        };
        let mut nominal_aggregates: BTreeMap<AggregateId, Arc<AggregateDef>> = selected
            .nominal_aggregates
            .iter()
            .map(|(id, ..)| {
                records
                    .nominal_aggregate_record(*id)
                    .map(|record| (*id, record))
                    .ok_or(SemanticInputError::MissingAggregate(*id))
            })
            .collect::<Result<_, _>>()?;
        // Content owns its full original checking inputs, not just values in its
        // physical fields. Retain those exact pins without rebinding the
        // producer's source-image reads as new checking admission.
        let mut proofs = vec![selected];
        let mut seen_proofs = jai_base::HashSet::default();
        let mut proof_types = Vec::new();
        let mut proof_constants = Vec::new();
        let mut contents = BTreeMap::<AggregateId, Arc<AggregateDef>>::new();
        while let Some(proof) = proofs.pop() {
            if !seen_proofs.insert(std::ptr::from_ref(proof)) {
                continue;
            }
            if proof.owner != self.owner {
                return Err(SemanticInputError::DifferentOwner.into());
            }
            proof_types = super::merge_record_vec(
                proof_types,
                proof.types.clone(),
                SemanticInputError::ChangedType,
            )?;
            proof_constants = super::merge_record_vec(
                proof_constants,
                proof.constants.clone(),
                SemanticInputError::ChangedConstant,
            )?;
            for read in proof.source_members.values() {
                if let Some(content) = read.content_publication() {
                    let id = content.aggregate_id();
                    let definition = content.definition();
                    proofs.push(content.selected_inputs());
                    // A direct read may retain the exact lexical predecessor
                    // of the selected composition. Keep the proof, but project
                    // the composition's physical layout, not its predecessor.
                    let definition = self
                        .member_facets
                        .completed_composition(id)
                        .filter(|completed| {
                            completed.retains_lexical_content(content)
                                && records.aggregate_record(id).is_some_and(|record| {
                                    Arc::ptr_eq(&record, completed.definition())
                                })
                        })
                        .map_or(definition, |completed| completed.definition());
                    // A nested producer retains its own Content read. If this
                    // executable already selected a completed composition,
                    // that read is provenance, not another layout selection.
                    // A direct Content demand still has to agree with it.
                    if !std::ptr::eq(proof, selected)
                        && self
                            .member_facets
                            .completed_composition(id)
                            .is_some_and(|completed| {
                                records.aggregate_record(id).is_some_and(|record| {
                                    Arc::ptr_eq(&record, completed.definition())
                                })
                            })
                    {
                        continue;
                    }
                    if contents
                        .get(&id)
                        .is_some_and(|previous| !Arc::ptr_eq(previous, definition))
                        || records.aggregate_record(id).is_some_and(|previous| {
                            previous.source_complete && !Arc::ptr_eq(&previous, definition)
                        })
                    {
                        return Err(SemanticInputError::ChangedAggregate(id).into());
                    }
                    contents.insert(id, Arc::clone(definition));
                }
            }
        }
        let proof_types = proof_types.into_iter().collect::<BTreeMap<_, _>>();
        let proof_constants = proof_constants.into_iter().collect::<BTreeMap<_, _>>();
        // Lowering can emit additional immutable values after checking seals.
        // Their IDs retain this issuer; aggregate contents instead retain the
        // checked construction's selected revision.
        let helpers = owner.records();
        let mut pending_types = types.into_iter().collect::<Vec<_>>();
        let mut pending_nominal_types = Vec::new();
        let mut pending_constants = constants.into_iter().collect::<Vec<_>>();
        let mut types = BTreeMap::new();
        let mut constants = BTreeMap::new();
        let mut aggregates = BTreeMap::new();
        // Preserve the complete immutable value closure of the proof, including
        // auxiliary values selected by a producer but not used in physical fields.
        // Unlike data demand below, this walk does not select aggregate contents.
        super::value_inputs::collect_selected_value_records(
            proof_types.keys().copied(),
            proof_constants.keys().copied(),
            |id| {
                let record = proof_types
                    .get(&id)
                    .cloned()
                    .or_else(|| records.type_record(id))
                    .or_else(|| helpers.type_record(id))?;
                types.insert(id, Arc::clone(&record));
                Some(record)
            },
            |id| {
                let record = proof_constants
                    .get(&id)
                    .cloned()
                    .or_else(|| records.constant_record(id))
                    .or_else(|| helpers.constant_record(id))?;
                constants.insert(id, Arc::clone(&record));
                Some(record)
            },
        )?;
        let mut pending_aggregates = selected
            .aggregates
            .iter()
            .map(|(id, _)| (*id, AggregateReach::Concrete))
            .chain(
                contents
                    .keys()
                    .copied()
                    .map(|id| (id, AggregateReach::Concrete)),
            )
            .collect::<Vec<_>>();
        let emitted_only = emitted.is_some();
        let mut layout_types = Vec::new();
        if let Some((inline, descriptive)) = emitted {
            layout_types.extend(inline.into_iter().map(|ty| (ty, false)));
            layout_types.extend(descriptive.into_iter().map(|ty| (ty, true)));
            pending_types.extend(layout_types.iter().map(|(ty, _)| *ty));
        }
        let mut layout_seen = BTreeSet::new();
        let mut layouts = BTreeMap::new();
        let mut pending_layouts = BTreeMap::new();
        let mut value_nominals = BTreeSet::new();
        let mut reached = BTreeMap::new();
        let needs_any_representation = std::cell::Cell::new(false);
        let mut selected_any_representation = false;
        loop {
            super::value_inputs::collect_selected_value_records(
                pending_types.drain(..),
                pending_constants.drain(..),
                |id| {
                    let record = proof_types
                        .get(&id)
                        .cloned()
                        .or_else(|| records.type_record(id))
                        .or_else(|| helpers.type_record(id))?;
                    if let Type::Aggregate { definition, .. } = record.as_ref() {
                        if emitted_only {
                            value_nominals.insert(*definition);
                        } else {
                            pending_aggregates.push((*definition, AggregateReach::Concrete));
                        }
                    }
                    if matches!(record.as_ref(), Type::Primitive(crate::PrimitiveType::Any)) {
                        needs_any_representation.set(true);
                    }
                    types.insert(id, Arc::clone(&record));
                    Some(record)
                },
                |id| {
                    let record = proof_constants
                        .get(&id)
                        .cloned()
                        .or_else(|| records.constant_record(id))
                        .or_else(|| helpers.constant_record(id))?;
                    if matches!(record.as_ref(), ConstantValue::Any { .. }) {
                        needs_any_representation.set(true);
                    }
                    constants.insert(id, Arc::clone(&record));
                    Some(record)
                },
            )?;
            if needs_any_representation.get() && !selected_any_representation {
                pending_types.extend(representation(crate::PrimitiveType::Any)?);
                selected_any_representation = true;
            }
            while let Some((ty, full)) = layout_types.pop() {
                if !layout_seen.insert((ty, full)) {
                    continue;
                }
                let record = types
                    .get(&ty)
                    .cloned()
                    .or_else(|| records.type_record(ty))
                    .ok_or(SemanticInputError::MissingType(ty))?;
                if let Some(embedded) = record.embedded_storage_type() {
                    layout_types.push((embedded, full));
                    continue;
                }
                match record.as_ref() {
                    Type::Pointer { pointee, .. } if full => layout_types.push((*pointee, full)),
                    Type::ArrayView { element } | Type::ResizableArray { element }
                        if !placed_only && (!emitted_only || full) =>
                    {
                        layout_types.push((*element, full));
                    },
                    Type::Procedure {
                        parameters,
                        returns,
                        ..
                    } if !placed_only && (!emitted_only || full) => {
                        // Inline procedure storage is pointer-sized. Emitted call ABI
                        // layouts are rooted separately by the executable signatures;
                        // value closure still retains the attached signature's types.
                        layout_types
                            .extend(parameters.iter().map(|parameter| (parameter.ty, full)));
                        layout_types.extend(returns.iter().map(|ty| (*ty, full)));
                    },
                    Type::Aggregate { definition, .. } => {
                        if layouts
                            .get(definition)
                            .is_some_and(|previous| *previous >= full)
                        {
                            continue;
                        }
                        pending_layouts
                            .entry(*definition)
                            .and_modify(|previous| *previous |= full)
                            .or_insert(full);
                        pending_aggregates.push((*definition, AggregateReach::Concrete));
                    },
                    _ => {},
                }
            }
            for (id, reach) in std::mem::take(&mut pending_aggregates) {
                // A template edge can precede a concrete request for the
                // same definition. Only a concrete visit reads its fields.
                let layout = if reach == AggregateReach::Concrete {
                    pending_layouts.remove(&id)
                } else {
                    None
                };
                let already_reached = reached.get(&id).is_some_and(|previous| *previous >= reach);
                if already_reached && layout.is_none() {
                    continue;
                }
                let definition = contents
                    .get(&id)
                    .cloned()
                    .or_else(|| records.aggregate_record(id))
                    .ok_or(SemanticInputError::MissingAggregate(id))?;
                let fields = if reach == AggregateReach::Concrete {
                    projection_member_product(id, definition.field_records())?
                } else {
                    None
                };
                if let Some(full) = layout {
                    layouts.insert(id, full);
                    layout_types.extend(definition.underlying.map(|ty| (ty, full)));
                    layout_types.extend(definition.union_tag.iter().map(|tag| (tag.ty, full)));
                    if let Some(fields) = &fields {
                        layout_types.extend(
                            fields
                                .iter()
                                .filter_map(|field| field.ty().map(|ty| (ty, full))),
                        );
                    }
                }
                if already_reached {
                    continue;
                }
                pending_types.extend(definition.underlying);
                pending_types.extend(definition.union_tag.iter().map(|tag| tag.ty));
                pending_aggregates.extend(
                    definition
                        .template
                        .map(|template| (template, AggregateReach::Template)),
                );
                for parameter in &definition.parameters {
                    pending_types.extend(parameter.ty);
                    if let Some(value) = parameter.default.resolved() {
                        pending_types.push(value.ty);
                        pending_constants.push(value.value);
                    }
                }
                // Layout alone does not observe omitted values, associated
                // constants, or enum declarations in an already placed value.
                let observes_content = !placed_only
                    || contents.contains_key(&id)
                    || selected
                        .aggregates
                        .binary_search_by_key(&id, |(key, _)| *key)
                        .is_ok();
                if reach == AggregateReach::Concrete && observes_content {
                    if let Some(members) = projection_member_product(id, definition.enum_members())?
                    {
                        pending_constants
                            .extend(members.members().iter().map(|member| member.payload.value));
                    }
                    if let Some(fields) = fields {
                        for field in fields.iter() {
                            pending_types.extend(field.ty());
                            pending_constants.extend(field.default_value());
                        }
                    }
                    if let Some(members) =
                        projection_member_product(id, definition.associated_declarations())?
                    {
                        for member in members.iter() {
                            // A nested declaration retains a type name, not its
                            // layout or values, just as in aggregate instantiation.
                            match member.payload.value {
                                crate::AggregateDeclarationValue::NonConstant => {
                                    pending_nominal_types.extend(member.payload.ty.final_type());
                                },
                                crate::AggregateDeclarationValue::Constant(_)
                                | crate::AggregateDeclarationValue::AwaitingOwner
                                | crate::AggregateDeclarationValue::OwnedConstant => {
                                    pending_types.extend(member.payload.ty.final_type());
                                },
                            }
                            if let crate::AggregateDeclarationValue::Constant(value) =
                                member.payload.value
                            {
                                pending_constants.push(value);
                            }
                        }
                    }
                    if definition.key.kind == crate::AggregateKind::Interface
                        && let Some(requirements) =
                            projection_member_product(id, definition.interface_requirements())?
                    {
                        for requirement in requirements.iter() {
                            pending_types.push(requirement.payload.ty);
                        }
                    }
                }
                reached.insert(id, reach);
                aggregates.insert(id, definition);
            }
            let mut nominal_headers = BTreeSet::new();
            super::value_inputs::collect_selected_value_records(
                pending_nominal_types.drain(..),
                [],
                |id| {
                    let record = proof_types
                        .get(&id)
                        .cloned()
                        .or_else(|| records.type_record(id))
                        .or_else(|| helpers.type_record(id))?;
                    if let Type::Aggregate { definition, .. } = record.as_ref() {
                        nominal_headers.insert(*definition);
                    }
                    types.insert(id, Arc::clone(&record));
                    Some(record)
                },
                |id| {
                    let record = proof_constants
                        .get(&id)
                        .cloned()
                        .or_else(|| records.constant_record(id))
                        .or_else(|| helpers.constant_record(id))?;
                    constants.insert(id, Arc::clone(&record));
                    Some(record)
                },
            )?;
            nominal_headers.append(&mut value_nominals);
            for id in nominal_headers {
                let header = records
                    .nominal_aggregate_record(id)
                    .ok_or(SemanticInputError::MissingAggregate(id))?;
                nominal_aggregates.entry(id).or_insert(header);
            }
            if layout_types.is_empty()
                && pending_types.is_empty()
                && pending_constants.is_empty()
                && pending_aggregates.is_empty()
            {
                let mut receipt = SemanticInputReceipt {
                    owner: self.owner,
                    image_revision: Some(self.source.revision()),
                    types: types
                        .iter()
                        .map(|(id, record)| (*id, Arc::clone(record)))
                        .collect(),
                    constants: constants
                        .iter()
                        .map(|(id, record)| (*id, Arc::clone(record)))
                        .collect(),
                    aggregates: aggregates
                        .iter()
                        .map(|(id, record)| (*id, Arc::clone(record)))
                        .collect(),
                    nominal_aggregates: nominal_aggregates
                        .iter()
                        .map(|(id, record)| (*id, record.key.clone(), record.source))
                        .collect(),
                    source_members: SourceReads::default(),
                };
                let concrete_aggregates = if emitted_only {
                    layouts.into_keys().collect()
                } else {
                    reached
                        .into_iter()
                        .filter_map(|(id, reach)| (reach == AggregateReach::Concrete).then_some(id))
                        .collect()
                };
                if bodies.is_some() {
                    records.validate_executable_aggregates(
                        &aggregates
                            .keys()
                            .copied()
                            .chain(nominal_aggregates.keys().copied())
                            .collect(),
                        &concrete_aggregates,
                    )?;
                }
                receipt.merge_selected(selected)?;
                let reflection_nominals = self
                    .source
                    .reflection_nominals
                    .iter()
                    .filter(|(id, _)| {
                        nominal_aggregates.contains_key(id) && !aggregates.contains_key(id)
                    })
                    .map(|(id, record)| (*id, Arc::clone(record)))
                    .collect();
                return Ok(SemanticDataProjection {
                    stores: SemanticStoresImage {
                        owner: self.owner,
                        universe: self.source.universe_id(),
                        revision: self.source.revision(),
                        stores: Arc::new(SemanticSourceStores {
                            types: TypeInterner::from_selected_records(types),
                            constants: ConstantInterner::from_selected_records(constants),
                            aggregates: AggregateStore::from_selected_records(
                                aggregates,
                                self.source.aggregates(),
                            ),
                        }),
                        construction: Some(Arc::new(self.clone())),
                        reflection_nominals: Arc::new(reflection_nominals),
                    },
                    receipt,
                    nominal_aggregates,
                    concrete_aggregates,
                });
            }
        }
    }

    pub fn image_records(&self) -> SemanticImageRecords<'_> {
        SemanticImageRecords {
            backing: ImmutableRecordBacking::Construction(self),
            executable_bodies: None,
            require_source_layout: false,
        }
    }

    /// The issued input for a physical placement. Records require a Shape or
    /// Content proof, but an enum has the size and alignment of its backing
    /// type; completing the value set does not add storage dependencies.
    pub fn placed_value_layout_receipt(&self, id: AggregateId) -> Option<SemanticInputReceipt> {
        use super::source_members::{SourceRead, SourceReadKey};
        let records = self.image_records();
        let physical = records.aggregate_record(id)?;
        if matches!(
            physical.key.kind,
            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
        ) && let Some(backing) = physical.underlying
        {
            // Value selection can already retain the completed enum while
            // placement needs only the backing. Do not join a subsequent,
            // separately issued Shape against that exact value-set pin. The
            // reader uses this immutable record's backing, not a live lookup.
            let mut receipt = records.selected_nominal_types([backing]).ok()?;
            receipt
                .nominal_aggregates
                .push((id, physical.key.clone(), physical.source));
            receipt
                .nominal_aggregates
                .sort_unstable_by_key(|(id, ..)| *id);
            self.authenticates(&receipt).ok()?;
            return Some(receipt);
        }
        let shape = match self
            .aggregate_pins
            .source
            .get(&SourceReadKey::SelectedShape(id))
        {
            Some(SourceRead::SelectedShape(shape)) => Some(shape),
            _ => None,
        };
        match PhysicalProof::from_image(Some(self), &physical) {
            PhysicalProof::Shape(issued)
                if shape.is_none_or(|shape| shape.same_issuance(issued)) =>
            {
                // The issuer's receipt is live/owner-relative. Projection
                // needs a receipt for this exact immutable snapshot.
                let mut receipt = issued.read_receipt();
                receipt.image_revision = Some(self.source.revision());
                self.authenticates(&receipt).ok()?;
                Some(receipt)
            },
            PhysicalProof::Content(content)
                if shape.is_none_or(|shape| content.closes_shape(shape)) =>
            {
                let mut source_members = SourceReads::default();
                source_members.insert(
                    SourceReadKey::Content(id),
                    content.committed_read(self.owner).ok()?,
                );
                Some(SemanticInputReceipt {
                    owner: self.owner,
                    image_revision: Some(self.source.revision()),
                    types: Vec::new(),
                    constants: Vec::new(),
                    aggregates: Vec::new(),
                    nominal_aggregates: Vec::new(),
                    source_members,
                })
            },
            _ => None,
        }
    }

    /// Whether `record` is this image's exact completed composition and the
    /// checking reader would reopen only its retained lexical predecessor.
    /// An independent publication or pending writer remains a separate read.
    pub fn composition_subsumes_lexical_content(
        &self,
        record: &AggregateDef,
        reader: &SemanticRecords<'_>,
    ) -> bool {
        let SemanticRecordsBacking::ConstructionImage {
            source,
            member_facets,
            ..
        } = &reader.backing
        else {
            return false;
        };
        let Some(composition) = self.member_facets.completed_composition(record.id) else {
            return false;
        };
        record.source_complete
            && Arc::ptr_eq(source, &self.source)
            && std::ptr::eq(composition.definition().as_ref(), record)
            && self
                .aggregate_pins
                .get(&record.id)
                .is_some_and(|pin| std::ptr::eq(pin.as_ref(), record))
            && source_members::try_borrow_records(member_facets)
                .is_ok_and(|facets| facets.retains_composition_predecessor(composition))
    }
    /// Project result types and optional constant tokens from an authenticated
    /// producer selection. The receipt carries nominal identity, not layouts or
    /// other operand reads. A type's presence in the image alone is insufficient.
    pub fn project_selected_nominal_values(
        &self,
        original: &SemanticInputReceipt,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.authenticates(original)?;
        let records = self.image_records();
        let projected = records.selected_nominal_values(types, constants)?;
        for id in projected.type_ids() {
            if original
                .types
                .binary_search_by_key(&id, |(id, _)| *id)
                .is_err()
            {
                return Err(SemanticInputError::MissingType(id));
            }
        }
        for id in projected.constant_ids() {
            if original
                .constants
                .binary_search_by_key(&id, |(id, _)| *id)
                .is_err()
            {
                return Err(SemanticInputError::MissingConstant(id));
            }
        }
        for (id, key, source) in &projected.nominal_aggregates {
            let selected = original
                .nominal_aggregates
                .iter()
                .any(|(selected, k, s)| selected == id && k == key && s == source)
                || original.aggregates.iter().any(|(selected, record)| {
                    selected == id && &record.key == key && &record.source == source
                })
                || matches!(original.source_members.get(&super::source_members::SourceReadKey::SelectedShape(*id)),
                    Some(super::source_members::SourceRead::SelectedShape(shape))
                        if &shape.definition().key == key && &shape.definition().source == source);
            if !selected {
                return Err(SemanticInputError::MissingAggregate(*id));
            }
        }
        Ok(projected)
    }

    /// Authenticate selected producer facts against this exact immutable
    /// construction, including helper values and aggregate revisions.
    pub fn authenticates(&self, selected: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        if selected.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if selected.image_revision != Some(self.source.revision()) {
            return Err(SemanticInputError::DifferentImage);
        }
        let records = self.image_records();
        for (id, expected) in &selected.types {
            if records
                .type_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &selected.constants {
            if records
                .constant_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        for (id, expected) in &selected.aggregates {
            if records
                .aggregate_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        if !selected.nominal_aggregates.is_empty() {
            for (id, key, source) in &selected.nominal_aggregates {
                let actual = records
                    .nominal_aggregate_record(*id)
                    .ok_or(SemanticInputError::MissingAggregate(*id))?;
                if &actual.key != key || actual.source != *source {
                    return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                }
            }
        }
        if !selected.source_members.is_empty() {
            for read in selected.source_members.values() {
                read.authenticate_image(&self.source, &self.member_facets)?;
            }
        }
        Ok(())
    }
}

impl<'a> SemanticImageRecords<'a> {
    /// Index immutable aggregate records once for this graph. Values are
    /// separately admitted through the projections' selected-value receipts.
    pub fn with_executable_bodies(
        mut self,
        bodies: &[Arc<SemanticDataProjection>],
    ) -> Result<Self, SemanticInputError> {
        let mut indexed = ExecutableBodyRecords::default();
        for body in bodies {
            if body.stores.owner_id() != self.owner_id()
                || body.stores.universe_id() != self.universe_id()
            {
                return Err(SemanticInputError::DifferentOwner);
            }
            for record in body.stores.aggregates().iter() {
                let proof = body.concrete_aggregates.contains(&record.id).then(|| {
                    PhysicalProof::for_executable_record(
                        body.stores.construction.as_deref(),
                        record,
                    )
                });
                indexed.add(record, proof);
            }
            for record in body.nominal_aggregates.values() {
                indexed.add(record, None);
            }
        }
        self.executable_bodies = Some(Arc::new(indexed));
        Ok(self)
    }

    /// Keep the graph's one index when sealing the successor of the entry
    /// record image used to derive demand.
    pub fn with_body_records_from(
        mut self,
        demand: &SemanticImageRecords<'_>,
    ) -> Result<Self, SemanticInputError> {
        if self.owner_id() != demand.owner_id() || self.universe_id() != demand.universe_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        self.executable_bodies = demand.executable_bodies.clone();
        Ok(self)
    }

    /// Seal only demanded facets. Canonical types and constants have already
    /// been authenticated by the caller's selected-value admission.
    pub fn selected_execution_stores(
        &self,
        types: &BTreeSet<TypeId>,
        constants: &BTreeSet<ConstId>,
        aggregates: &BTreeSet<AggregateId>,
        concrete: &BTreeSet<AggregateId>,
    ) -> Result<SemanticStoresImage, SemanticInputError> {
        for &id in self.source().reflection_nominals.keys() {
            if concrete.contains(&id) && self.aggregate_record(id).is_none() {
                return Err(SemanticInputError::MissingAggregate(id));
            }
        }
        self.validate_executable_aggregates(aggregates, concrete)?;
        self.select_stores_with_demands(
            types.iter().copied(),
            constants.iter().copied(),
            aggregates.iter().copied(),
            Some(concrete),
        )
    }

    fn validate_executable_aggregates(
        &self,
        aggregates: &BTreeSet<AggregateId>,
        concrete: &BTreeSet<AggregateId>,
    ) -> Result<(), SemanticInputError> {
        if let Some(bodies) = &self.executable_bodies {
            for id in aggregates {
                let Some(body) = bodies.aggregates.get(id) else {
                    continue;
                };
                let receiver = self.receiver_aggregate_record(*id);
                if body.nominal_conflict
                    || receiver.is_some_and(|record| {
                        record.key != body.nominal.key || record.source != body.nominal.source
                    })
                {
                    return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                }
                if concrete.contains(id) && self.select_executable_aggregate(*id, body).is_err() {
                    return Err(SemanticInputError::ChangedAggregate(*id));
                }
            }
        }
        Ok(())
    }

    /// A complete backing record participates as an exact selection. Only an
    /// unselected ambient incomplete shell may yield to a body unconditionally.
    fn select_executable_aggregate<'r>(
        &'r self,
        id: AggregateId,
        body: &'r ExecutableBodyAggregate,
    ) -> Result<Option<&'r Arc<AggregateDef>>, SemanticInputError> {
        let conflict = || SemanticInputError::ChangedAggregate(id);
        if body.concrete_conflict {
            return Err(conflict());
        }
        let retained = self.retained_aggregate_record(id);
        let ambient = self.source().aggregates().get(id);
        let receiver = retained.or_else(|| {
            ambient.filter(|record| {
                record.source_complete
                    || matches!(self.backing, ImmutableRecordBacking::Projection(_))
            })
        });
        let Some(first) = body.concrete[0].as_ref() else {
            return Ok(retained.or(ambient));
        };
        let second = body.concrete[1].as_ref();
        let view = |record: &'r PhysicalRecord| (&record.definition, record.proof());
        let Some(receiver) = receiver else {
            return second.map_or(Ok(Some(&first.definition)), |second| {
                join_physical(view(first), view(second))
                    .map(Some)
                    .ok_or_else(conflict)
            });
        };
        if second.is_none() && Arc::ptr_eq(receiver, &first.definition) {
            return Ok(Some(receiver));
        }
        let proof = match self.backing {
            ImmutableRecordBacking::Construction(image) => {
                PhysicalProof::for_executable_record(Some(image), receiver)
            },
            _ => PhysicalProof::ExactOnly,
        };
        // Form the receiver's equality group before taking a closure edge.
        // If it selects a third independent allocation, no one Shape can
        // authenticate all three distinct physical records.
        let chosen = match second {
            None => join_physical((receiver, proof), view(first)),
            Some(second) => {
                let pair = if Arc::ptr_eq(receiver, &first.definition) {
                    Some((first, second))
                } else if Arc::ptr_eq(receiver, &second.definition) {
                    Some((second, first))
                } else {
                    None
                };
                pair.and_then(|(same, other)| {
                    let common = if proof.agrees(&same.proof()) {
                        proof
                    } else {
                        PhysicalProof::ExactOnly
                    };
                    join_physical((receiver, common), view(other))
                })
            },
        };
        chosen.map(Some).ok_or_else(conflict)
    }

    /// Canonical Compiler node layouts admitted by declaration identity.
    /// Read current construction pins when they supersede the source shell.
    pub fn compiler_code_records(&self) -> Vec<Arc<AggregateDef>> {
        let mut ids = self
            .source()
            .aggregates()
            .iter()
            .map(|record| record.id)
            .collect::<BTreeSet<_>>();
        if let ImmutableRecordBacking::Construction(image) = self.backing {
            ids.extend(image.aggregate_pins.keys().copied());
        }
        ids.into_iter()
            .filter_map(|id| self.aggregate_record(id))
            .filter(|record| record.code_node_base || record.code_node_kind.is_some())
            .collect()
    }

    pub(crate) fn aggregate_has_resolved_type_identity(&self, id: AggregateId) -> bool {
        self.aggregate_record(id)
            .or_else(|| match self.backing {
                ImmutableRecordBacking::Construction(image) => {
                    image.nominal_shells.get(&id).cloned()
                },
                _ => None,
            })
            .is_some_and(|record| record.has_resolved_type_identity())
    }

    pub fn procedure_references(
        &self,
        roots: impl IntoIterator<Item = crate::ConstId>,
    ) -> crate::ProcedureConstantReferences {
        crate::constants::procedure_references_from(roots, |id| self.constant_record(id))
    }

    /// A value-edge walk can use the independently pinned composition instead
    /// of reopening its exact retained lexical Content. The receipt is unchanged.
    pub(super) fn authenticates_composed_value_edges(
        &self,
        receipt: &SemanticInputReceipt,
        pin: &Arc<AggregateDef>,
        content: &super::source_members::PublishedSourceMembers,
    ) -> bool {
        let ImmutableRecordBacking::Construction(image) = self.backing else {
            return false;
        };
        let id = pin.id;
        receipt.owner == image.owner
            && receipt.image_revision == Some(image.source.revision())
            && image
                .aggregate_pins
                .get(&id)
                .is_some_and(|record| Arc::ptr_eq(record, pin))
            && self
                .aggregate_record(id)
                .is_some_and(|record| Arc::ptr_eq(&record, pin))
            && image
                .member_facets
                .source_content(id)
                .is_some_and(|retained| retained.same_publication(content))
            && image
                .member_facets
                .completed_composition(id)
                .is_some_and(|proof| {
                    Arc::ptr_eq(proof.definition(), pin) && proof.retains_lexical_content(content)
                })
    }

    pub fn authenticates(&self, selected: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        if selected.owner != self.owner_id() {
            return Err(SemanticInputError::DifferentOwner);
        }
        if selected.image_revision != Some(self.source().revision()) {
            return Err(SemanticInputError::DifferentImage);
        }
        for (id, expected) in &selected.types {
            let actual = self
                .type_record(*id)
                .ok_or(SemanticInputError::MissingType(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &selected.constants {
            let actual = self
                .constant_record(*id)
                .ok_or(SemanticInputError::MissingConstant(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        for (id, expected) in &selected.aggregates {
            let actual = self
                .aggregate_record(*id)
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        for (id, key, source) in &selected.nominal_aggregates {
            let (actual_key, actual_source) = self
                .aggregate_identity(*id)
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if &actual_key != key || actual_source != *source {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        if !selected.source_members.is_empty() {
            match self.backing {
                ImmutableRecordBacking::Construction(image) => {
                    for read in selected.source_members.values() {
                        read.authenticate_image(&image.source, &image.member_facets)?;
                    }
                },
                ImmutableRecordBacking::Projection(projection) => {
                    // Admission already authenticated these exact reads against
                    // the original construction. Retaining them is not admission
                    // of another publication or another image's member binding.
                    for (key, read) in &selected.source_members {
                        if !projection
                            .receipt
                            .source_members
                            .get(key)
                            .is_some_and(|retained| retained.same_facet(read))
                        {
                            return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
                        }
                    }
                },
                ImmutableRecordBacking::Source(_) => {
                    return Err(SemanticInputError::NotImageConstruction);
                },
            }
        }
        Ok(())
    }

    fn source(&self) -> &SemanticStoresImage {
        match self.backing {
            ImmutableRecordBacking::Source(image) => image,
            ImmutableRecordBacking::Construction(image) => &image.source,
            ImmutableRecordBacking::Projection(projection) => &projection.stores,
        }
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.source().owner_id()
    }

    pub fn universe_id(&self) -> crate::SemanticUniverseId {
        self.source().universe_id()
    }

    pub fn type_reference(&self, ty: TypeId) -> Option<SemanticTypeReference> {
        let record = self.type_record(ty)?;
        let denotation = SemanticTypeDenotation::from_record(self.owner_id(), &record);
        if let SemanticTypeDenotation::Aggregate(reference) = denotation {
            self.aggregate_identity(reference.aggregate_id())?;
        }
        Some(SemanticTypeReference {
            owner: self.owner_id(),
            ty,
            denotation,
        })
    }

    pub fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.source().types().get_shared(id).or_else(|| {
            if let ImmutableRecordBacking::Construction(image) = self.backing {
                image.helper_types.get(&id).cloned()
            } else {
                None
            }
        })
    }

    pub fn find_type(&self, ty: &Type) -> Option<TypeId> {
        self.source().types().find(ty).or_else(|| {
            if let ImmutableRecordBacking::Construction(image) = self.backing {
                image
                    .helper_types
                    .iter()
                    .find_map(|(id, record)| (record.as_ref() == ty).then_some(*id))
            } else {
                None
            }
        })
    }

    pub fn find_canonical_aggregate(
        &self,
        kind: crate::AggregateKind,
        name: &str,
    ) -> Option<AggregateId> {
        self.source()
            .aggregates()
            .find_canonical(kind, name)
            .or_else(|| match self.backing {
                ImmutableRecordBacking::Construction(image) => {
                    image.member_facets.compiler_abi_content(kind, name)
                },
                _ => None,
            })
    }

    /// Find a constant already admitted to these immutable records.
    pub fn find_constant(&self, value: &ConstantValue) -> Option<ConstId> {
        self.source().constants().find(value).or_else(|| {
            if let ImmutableRecordBacking::Construction(image) = self.backing {
                image
                    .helper_constants
                    .iter()
                    .find_map(|(id, record)| (record.as_ref() == value).then_some(*id))
            } else {
                None
            }
        })
    }

    pub fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        self.source().constants().get_shared(id).or_else(|| {
            if let ImmutableRecordBacking::Construction(image) = self.backing {
                image.helper_constants.get(&id).cloned()
            } else {
                None
            }
        })
    }

    /// Project executable demand without copying unrelated source availability.
    /// Numeric IDs and selected record allocations remain unchanged.
    /// Nominal headers stay available for identity; this selection does not
    /// admit their member contents or representation.
    pub fn selected_stores(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        aggregates: impl IntoIterator<Item = AggregateId>,
    ) -> Result<SemanticStoresImage, SemanticInputError> {
        self.select_stores_with_demands(types, constants, aggregates, None)
    }

    fn select_stores_with_demands(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        aggregates: impl IntoIterator<Item = AggregateId>,
        concrete: Option<&BTreeSet<AggregateId>>,
    ) -> Result<SemanticStoresImage, SemanticInputError> {
        let source = self.source();
        // Backend promotions discover canonical primitives without source spelling.
        let primitives = TypeInterner::builtin_types().filter_map(|ty| source.types().find(&ty));
        let types = types
            .into_iter()
            .chain(primitives)
            .map(|id| {
                self.type_record(id)
                    .map(|record| (id, record))
                    .ok_or(SemanticInputError::MissingType(id))
            })
            .collect::<Result<_, _>>()?;
        let constants = constants
            .into_iter()
            .map(|id| {
                self.constant_record(id)
                    .map(|record| (id, record))
                    .ok_or(SemanticInputError::MissingConstant(id))
            })
            .collect::<Result<_, _>>()?;
        let mut physical = BTreeMap::new();
        let mut reflection_nominals = BTreeMap::new();
        for id in aggregates {
            if concrete.is_some_and(|concrete| !concrete.contains(&id)) {
                // Availability in the source is not an executable selection.
                // Nominal demand does not seal the record's member constants.
                let record = self
                    .nominal_aggregate_record(id)
                    .ok_or(SemanticInputError::MissingAggregate(id))?;
                reflection_nominals.insert(id, record);
                continue;
            }
            if let Some(record) = self.aggregate_record(id) {
                physical.insert(id, record);
            } else if concrete.is_some() {
                return Err(SemanticInputError::MissingAggregate(id));
            } else {
                let record = self
                    .nominal_aggregate_record(id)
                    .ok_or(SemanticInputError::MissingAggregate(id))?;
                if source.reflection_nominals.contains_key(&id) {
                    reflection_nominals.insert(id, record);
                } else {
                    physical.insert(id, record);
                }
            }
        }
        Ok(SemanticStoresImage {
            owner: source.owner,
            universe: source.universe,
            revision: source.revision,
            stores: Arc::new(SemanticSourceStores {
                types: TypeInterner::from_selected_records(types),
                constants: ConstantInterner::from_selected_records(constants),
                aggregates: AggregateStore::from_selected_records(physical, source.aggregates()),
            }),
            reflection_nominals: Arc::new(reflection_nominals),
            construction: match self.backing {
                ImmutableRecordBacking::Construction(image) => Some(Arc::new(image.clone())),
                ImmutableRecordBacking::Source(image) => image.construction.clone(),
                ImmutableRecordBacking::Projection(projection) => {
                    projection.stores.construction.clone()
                },
            },
        })
    }

    pub fn aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        let Some(body) = self
            .executable_bodies
            .as_ref()
            .and_then(|bodies| bodies.aggregates.get(&id))
        else {
            return self.receiver_aggregate_record(id).cloned();
        };
        // Demand discovery still needs a record to report a conflicting pair
        // at final admission. Successful discovery and sealing share the join.
        match self.select_executable_aggregate(id, body) {
            Ok(record) => record.cloned(),
            Err(_) => self.receiver_aggregate_record(id).cloned().or_else(|| {
                body.concrete[0]
                    .as_ref()
                    .map(|record| Arc::clone(&record.definition))
            }),
        }
    }

    fn receiver_aggregate_record(&self, id: AggregateId) -> Option<&Arc<AggregateDef>> {
        self.retained_aggregate_record(id)
            .or_else(|| self.source().aggregates().get(id))
    }

    /// By-value dependencies of an already selected physical record. An
    /// immutable nominal fallback or an incomplete member view is not proof.
    pub fn retained_layout_dependencies(
        &self,
        id: AggregateId,
    ) -> Result<RetainedLayoutDependencies, crate::MemberProductUnavailable> {
        let Some(record) = self.retained_aggregate_record(id) else {
            return Ok(None);
        };
        if !self
            .aggregate_layout_record(id)
            .is_some_and(|actual| Arc::ptr_eq(record, &actual))
        {
            return Err(crate::MemberProductUnavailable::Pending);
        }
        if record.physical_field_records()?.is_some_and(|fields| {
            fields.iter().any(|field| {
                field.ty().is_none() || field.layout().placement.is_unresolved_authored()
            })
        }) || (matches!(
            record.key.kind,
            crate::AggregateKind::Enum | crate::AggregateKind::EnumFlags
        ) && record.underlying.is_none())
        {
            return Err(crate::MemberProductUnavailable::Pending);
        }
        Ok(Some((
            Arc::clone(record),
            record.source_content_type_dependencies()?,
        )))
    }

    fn retained_aggregate_record(&self, id: AggregateId) -> Option<&Arc<AggregateDef>> {
        let ImmutableRecordBacking::Construction(image) = self.backing else {
            return None;
        };
        let pins = &image.aggregate_pins;
        if let Some(record) = pins.get(&id) {
            return Some(record);
        }
        // A frozen Content read selects its own physical record. A namespace
        // view available to the checker is not a layout read by this scope.
        use super::source_members::SourceReadKey;
        if let Some(content) = pins
            .source
            .get(&SourceReadKey::Content(id))
            .and_then(|read| read.content_publication())
            && image.member_facets.selected_namespace_view(id).is_some()
            && image.member_facets.selected_shape(id).is_none()
            && image.member_facets.completed_composition(id).is_none()
            && image
                .member_facets
                .source_content(id)
                .is_some_and(|available| available.same_publication(content))
            && !pins.source.contains_key(&SourceReadKey::SelectedShape(id))
            && !pins
                .source
                .contains_key(&SourceReadKey::SelectedNamespace(id))
            && !pins
                .source
                .conflicts_with_completed_record(content.definition())
        {
            return Some(content.definition());
        }
        image
            .member_facets
            .admitted_dependency_record(id, &pins.source)
    }

    /// Read the declared backing of the frozen enum without requiring layout
    /// or member values. Body layout must still consume its checked Shape.
    pub fn enum_backing_type(&self, ty: TypeId) -> Option<TypeId> {
        let ty = self.type_record(ty)?;
        let Type::Aggregate { definition, .. } = ty.as_ref() else {
            return None;
        };
        let header = self.nominal_aggregate_record(*definition)?;
        let backing = super::member_shapes::declared_enum_backing(&header)?;
        self.type_record(backing)?;
        Some(backing)
    }

    /// Read nominal identity without granting access to aggregate members.
    pub fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(AggregateKey, Option<crate::AggregateSourceId>)> {
        self.nominal_aggregate_record(id)
            .map(|record| (record.key.clone(), record.source))
    }

    /// Whether the projection pinned this nominal without demanding members.
    /// Neither live records nor receiver fallback can provide this proof.
    pub fn retains_projected_nominal_only(&self, id: AggregateId) -> bool {
        matches!(self.backing, ImmutableRecordBacking::Projection(projection)
            if projection.nominal_aggregates.contains_key(&id)
                && !projection.concrete_aggregates.contains(&id))
    }

    /// Borrow the actual immutable nominal behind an issued reference, including
    /// constructor captures, without claiming a completed member product.
    pub fn resolve_aggregate_reference(
        &self,
        reference: SemanticAggregateReference,
    ) -> Option<Arc<AggregateDef>> {
        (reference.owner() == self.owner_id())
            .then(|| self.nominal_aggregate_record(reference.aggregate_id()))
            .flatten()
    }

    /// Retain nominal classification without granting member-content access.
    pub fn nominal_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        if let Some(record) = self.aggregate_record(id) {
            return Some(record);
        }
        match self.backing {
            ImmutableRecordBacking::Construction(image) => image
                .nominal_shells
                .get(&id)
                .or_else(|| image.source.reflection_nominals.get(&id))
                .cloned(),
            ImmutableRecordBacking::Projection(projection) => projection
                .nominal_aggregates
                .get(&id)
                .or_else(|| projection.stores.reflection_nominals.get(&id))
                .cloned(),
            ImmutableRecordBacking::Source(image) => image.reflection_nominals.get(&id).cloned(),
        }
        .or_else(|| {
            self.executable_bodies.as_ref().and_then(|bodies| {
                bodies
                    .aggregates
                    .get(&id)
                    .map(|record| Arc::clone(&record.nominal))
            })
        })
    }

    /// Select reachable values from this immutable source or construction image.
    pub fn selected_values(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        SemanticInputReceipt::from_value_roots(
            self.owner_id(),
            Some(self.source().revision()),
            types,
            constants,
            |id| self.type_record(id),
            |id| self.constant_record(id),
        )
    }

    /// Select type roots and the nominal identities needed to use them in
    /// another construction. This does not select aggregate member content.
    pub fn selected_nominal_types(
        &self,
        types: impl IntoIterator<Item = TypeId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.selected_nominal_values(types, [])
    }

    /// Select value roots for transport into another construction. Carry the
    /// nominal identity of reachable aggregate types, never their layouts.
    pub fn selected_nominal_values(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        self.selected_values(types, constants)?
            .with_value_nominals(|id| {
                self.nominal_aggregate_record(id)
                    .map(|record| (record.key.clone(), record.source))
            })
    }

    /// Physical body readers may only use a selected Shape or closed source
    /// members, not a nominal shell that happens to carry authored fields.
    pub fn for_body_layout(mut self) -> Self {
        self.require_source_layout = true;
        self
    }

    /// A frozen, authenticated Shape is physical layout evidence without
    /// waiting for the instance's defaults and other Content.
    pub fn aggregate_layout_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        if let ImmutableRecordBacking::Construction(image) = self.backing
            && let Some(shape) = image.member_facets.selected_shape(id)
            && let Some(record) = self.aggregate_record(id)
            && Arc::ptr_eq(&record, shape.definition())
        {
            return Some(record);
        }
        self.finalized_aggregate_record(id).filter(|record| {
            !self.require_source_layout || record.source.is_none() || record.source_complete
        })
    }

    pub fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregate_record(id).filter(|definition| {
            definition
                .instance_state()
                .is_none_or(|state| matches!(state, crate::AggregateInstanceState::Finalized(_)))
        })
    }

    fn aggregates(&self) -> impl Iterator<Item = &Arc<AggregateDef>> {
        let source = Some(self.source());
        let facets = match self.backing {
            ImmutableRecordBacking::Source(_) | ImmutableRecordBacking::Projection(_) => None,
            ImmutableRecordBacking::Construction(image) => Some(&image.member_facets),
        };
        source
            .into_iter()
            .flat_map(|source| source.aggregates().iter())
            .map(|record| self.retained_aggregate_record(record.id).unwrap_or(record))
            .chain(
                facets
                    .into_iter()
                    .flat_map(|facets| facets.records())
                    .filter(move |record| {
                        source.is_none_or(|source| source.aggregates().get(record.id).is_none())
                    })
                    .map(|record| self.retained_aggregate_record(record.id).unwrap_or(record))
                    .scan(std::collections::BTreeSet::new(), |seen, record| {
                        Some(seen.insert(record.id).then_some(record))
                    })
                    .flatten(),
            )
    }

    pub(crate) fn aggregate_records(&self) -> Vec<Arc<AggregateDef>> {
        self.aggregates().cloned().collect()
    }

    pub fn code_node_base_record(&self) -> Option<Arc<AggregateDef>> {
        self.aggregates()
            .find(|definition| {
                definition.code_node_base
                    && definition.instance_state().is_none_or(|state| {
                        matches!(state, crate::AggregateInstanceState::Finalized(_))
                    })
            })
            .cloned()
    }
}

impl crate::MemberPathRecords for SemanticImageRecords<'_> {
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.type_record(id)
    }

    fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(AggregateKey, Option<crate::AggregateSourceId>)> {
        self.aggregate_identity(id)
    }

    fn aggregate_instance_state(&self, id: AggregateId) -> Option<crate::AggregateInstanceState> {
        self.nominal_aggregate_record(id)
            .and_then(|record| record.instance_state())
    }

    fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.finalized_aggregate_record(id)
    }

    fn admitted_shape_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregate_layout_record(id)
    }

    fn owns_builder(&self, builder: &crate::AggregateInstanceBuilder) -> bool {
        self.aggregate_record(builder.id())
            .is_some_and(|record| builder.owns_shell(&record))
    }

    fn source_namespace_read(
        &self,
        id: AggregateId,
    ) -> Result<Option<SourceNamespaceRead>, SemanticInputError> {
        let ImmutableRecordBacking::Construction(image) = self.backing else {
            return Ok(None);
        };
        if image.member_facets.selected_namespace(id).is_some()
            || image.member_facets.selected_shape(id).is_some()
            || image.member_facets.source_content(id).is_some()
            || image.member_facets.supporting_aggregate(id).is_some()
        {
            return Ok(None);
        }
        Ok(
            SourceMemberNamespaceRead::from_frozen(&image.source, &image.member_facets, id)
                .map(SourceNamespaceRead::Ready),
        )
    }

    fn source_member_type(
        &self,
        namespace: &SourceMemberNamespaceRead,
        member: crate::AggregateMemberId,
    ) -> Result<SourceMemberTypeRead, SemanticInputError> {
        let ImmutableRecordBacking::Construction(image) = self.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let key = SourceReadKey::Member(namespace.aggregate_id(), member);
        if let Some(SourceRead::Member(selected)) = image.aggregate_pins.source.get(&key) {
            if selected.namespace() != namespace {
                return Err(SemanticInputError::DifferentImage);
            }
            return Ok(SourceMemberTypeRead::Ready(selected.clone()));
        }
        ResolvedSourceMember::from_frozen(
            &image.source,
            &image.member_facets,
            namespace,
            member,
            &|ty| self.type_record(ty),
            &|id| self.aggregate_has_resolved_type_identity(id),
        )
    }

    fn source_content_read(
        &self,
        id: AggregateId,
    ) -> Result<Option<SourceContentRead>, SemanticInputError> {
        let ImmutableRecordBacking::Construction(image) = self.backing else {
            return Ok(None);
        };
        if image.member_facets.selected_namespace(id).is_some()
            && image.member_facets.selected_shape(id).is_none()
        {
            return Ok(None);
        }
        if let Some(shape) = image.member_facets.selected_shape(id) {
            return Ok(Some(SourceContentRead::Ready(Arc::clone(
                shape.definition(),
            ))));
        }
        if let Some(publication) = image.member_facets.source_content(id) {
            return Ok(Some(SourceContentRead::Ready(
                publication.definition().clone(),
            )));
        }
        if let Some(namespace) =
            SourceMemberNamespaceRead::from_frozen(&image.source, &image.member_facets, id)
        {
            return Ok(Some(SourceContentRead::Pending(
                PendingSourceContentRead::new(namespace),
            )));
        }
        Ok(None)
    }
}

#[cfg(test)]
#[path = "image_records/projection_tests.rs"]
mod projection_tests;

#[cfg(test)]
mod tests;

fn unit_output_join_refusal(error: &SemanticInputError) {
    if matches!(error, SemanticInputError::ChangedAggregateIdentity(_)) {
        jai_telemetry::event(jai_telemetry::Event::UnitOutputJoinRefused);
    }
}

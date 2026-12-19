use super::*;

impl std::fmt::Debug for SemanticStoresImage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SemanticStoresImage")
            .field("owner", &self.owner)
            .field("universe", &self.universe)
            .field("revision", &self.revision)
            .field("store_entry_count", &self.stores.snapshot_entry_count())
            .field("has_construction", &self.construction.is_some())
            .finish()
    }
}

impl SemanticStoreOwner {
    pub fn snapshot(&self) -> SemanticStoresImage {
        let state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        snapshot_state(&state, self.state.identity)
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.state.identity.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.state.identity.universe
    }

    pub fn revision(&self) -> u64 {
        self.state
            .stores
            .lock()
            .expect("semantic store owner was poisoned")
            .revision
    }

    pub fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub fn matches_image(&self, image: &SemanticStoresImage) -> bool {
        self.owner_id() == image.owner
    }
}

impl SemanticStoresImage {
    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Authenticate a receipt's demanded aggregate records against this image.
    ///
    /// Live receipts have no image revision and are checked by their exact
    /// aggregate pins. Image-backed receipts must also name this image's
    /// revision. An empty receipt establishes no semantic readiness.
    pub fn authenticates_aggregate_inputs(
        &self,
        receipt: &SemanticInputReceipt,
    ) -> Result<(), SemanticInputError> {
        if receipt.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if receipt
            .image_revision
            .is_some_and(|revision| revision != self.revision)
        {
            return Err(SemanticInputError::DifferentImage);
        }
        for (id, expected) in &receipt.types {
            let actual = self
                .stores
                .types
                .get_shared(*id)
                .ok_or(SemanticInputError::MissingType(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in &receipt.constants {
            let actual = self
                .stores
                .constants
                .get_shared(*id)
                .ok_or(SemanticInputError::MissingConstant(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        for (id, expected) in &receipt.aggregates {
            let actual = self
                .stores
                .aggregates
                .get(*id)
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if !Arc::ptr_eq(actual, expected) {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        for (id, key, source) in &receipt.nominal_aggregates {
            let actual = self
                .stores
                .aggregates
                .get(*id)
                .or_else(|| self.reflection_nominals.get(id))
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if &actual.key != key || actual.source != *source {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        Ok(())
    }

    pub fn records(&self) -> SemanticRecords<'_> {
        SemanticRecords {
            explicit_member_aggregate: None,
            backing: SemanticRecordsBacking::Image(self),
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            aggregates: Arc::new(Mutex::new(AggregateReadPins::default())),
            nominal_aggregates: Arc::new(Mutex::new(BTreeMap::new())),
            observation: None,
            owner: self.owner,
        }
    }

    pub fn types(&self) -> &TypeInterner {
        &self.stores.types
    }

    pub fn constants(&self) -> &ConstantInterner {
        &self.stores.constants
    }

    pub fn aggregates(&self) -> &AggregateStore {
        &self.stores.aggregates
    }

    /// The kind and declared type-application arity of a retained aggregate.
    /// This does not admit members or storage, even if the image has them.
    pub fn nominal_aggregate_header(
        &self,
        id: AggregateId,
    ) -> Option<(crate::AggregateKind, crate::AggregateArity)> {
        let record = self
            .stores
            .aggregates
            .get(id)
            .or_else(|| self.reflection_nominals.get(&id))?;
        Some((record.key.kind, record.arity()))
    }

    pub fn stores(&self) -> &SemanticSourceStores {
        &self.stores
    }

    pub fn builder(&self) -> SemanticStoresBuilder {
        SemanticStoresBuilder::from_image(Arc::new(self.clone()))
    }

    pub(super) fn from_builder(
        owner: SemanticStoreOwnerId,
        universe: SemanticUniverseId,
        revision: u64,
        stores: SemanticSourceStores,
    ) -> Self {
        Self {
            owner,
            universe,
            revision,
            stores: Arc::new(stores),
            construction: None,
            reflection_nominals: Arc::default(),
        }
    }
}

impl Deref for SemanticStoresImage {
    type Target = SemanticSourceStores;

    fn deref(&self) -> &Self::Target {
        &self.stores
    }
}

impl Deref for SemanticStoresBuilder {
    type Target = SemanticSourceStores;

    fn deref(&self) -> &Self::Target {
        &self.stores
    }
}

impl DerefMut for SemanticStoresBuilder {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.revision = jai_base::next_revision();
        self.stores.types.begin_private_records();
        self.stores.constants.begin_private_records();
        &mut self.stores
    }
}

/// A detached builder's rollback position for its type and constant records.
/// The position is not a numeric ID or a count of retained records.
#[derive(Clone, Copy, Debug)]
pub struct BuilderValueCheckpoint {
    owner: SemanticStoreOwnerId,
    types: usize,
    constants: usize,
}

impl SemanticStoresBuilder {
    /// Retain the exact immutable predecessor and copy its stores once for
    /// editing under a fresh owner in the same universe. Existing record IDs
    /// are preserved; source contents are cleared only in the working copy.
    pub fn from_image(source: Arc<SemanticStoresImage>) -> Self {
        let mut stores = source.stores.as_ref().clone();
        stores.types.begin_private_records();
        stores.constants.begin_private_records();
        stores.aggregates.clear_source_contents();
        Self {
            owner: SemanticStoreOwnerId::fresh(),
            universe: source.universe,
            revision: jai_base::next_revision(),
            stores,
            source: Some(source),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_stores_for_test(mut stores: SemanticSourceStores) -> Self {
        stores.types.begin_private_records();
        stores.constants.begin_private_records();
        stores.aggregates.clear_source_contents();
        Self {
            owner: SemanticStoreOwnerId::fresh(),
            universe: SemanticUniverseId::fresh(),
            revision: jai_base::next_revision(),
            stores,
            source: None,
        }
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn records(&self) -> SemanticRecords<'_> {
        SemanticRecords::from_stores(&self.stores, self.owner)
    }

    pub fn construction(&mut self) -> SemanticConstruction<'_> {
        self.stores.types.begin_private_records();
        self.stores.constants.begin_private_records();
        let owner = self.owner;
        SemanticConstruction {
            explicit_member_aggregate: None,
            backing: SemanticConstructionBacking::Builder(self),
            owner,
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            aggregates: Arc::new(Mutex::new(AggregateReadPins::default())),
            nominal_aggregates: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn checkpoint_value_records(&self) -> BuilderValueCheckpoint {
        BuilderValueCheckpoint {
            owner: self.owner,
            types: self.stores.types.record_cut(),
            constants: self.stores.constants.record_cut(),
        }
    }

    /// Discard type and constant records appended after a detached remapping
    /// checkpoint. The caller must first restore aggregate records and cannot
    /// retain references to discarded IDs. Live owners cannot roll back IDs.
    /// The checkpoint must belong to this builder.
    pub fn rollback_value_records(&mut self, checkpoint: BuilderValueCheckpoint) {
        assert_eq!(self.owner, checkpoint.owner, "foreign builder checkpoint");
        self.stores.constants.truncate(checkpoint.constants);
        self.stores.types.truncate(checkpoint.types);
        self.revision = jai_base::next_revision();
    }

    pub fn finish(self) -> SemanticStoresImage {
        SemanticStoresImage::from_builder(self.owner, self.universe, self.revision, self.stores)
    }

    /// Issue a read-only revision without retiring this builder. Appends use
    /// the same owner; existing receipt checks still authenticate each record
    /// against its original revision. As with `finish`, published IDs must
    /// never be rolled back and reused.
    pub fn snapshot(&self) -> SemanticStoresImage {
        SemanticStoresImage::from_builder(
            self.owner,
            self.universe,
            self.revision,
            self.stores.clone(),
        )
    }
}

impl SemanticConstructionImage {
    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn source_image(&self) -> &SemanticStoresImage {
        &self.source
    }

    /// Retain the exact source store backing, not a reconstruction from its
    /// universe or revision.
    pub fn source_image_arc(&self) -> Arc<SemanticStoresImage> {
        Arc::clone(&self.source)
    }
}

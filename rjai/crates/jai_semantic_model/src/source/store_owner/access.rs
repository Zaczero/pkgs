use super::*;

impl SemanticStoreOwner {
    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn read(&self) -> SemanticStoresRead<'_> {
        let identity = self.state.identity;
        SemanticStoresRead(
            self.state
                .stores
                .lock()
                .expect("semantic store owner was poisoned"),
            identity,
        )
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn write(&self) -> SemanticStoresWrite<'_> {
        let identity = self.state.identity;
        let mut state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        state.revision = jai_base::next_revision();
        SemanticStoresWrite(state, identity)
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn types(&self) -> TypeInternerRead<'_> {
        TypeInternerRead(self.read())
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn aggregates(&self) -> AggregateStoreRead<'_> {
        AggregateStoreRead(self.read())
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn constants(&self) -> ConstantInternerRead<'_> {
        ConstantInternerRead(self.read())
    }

    /// One immutable record from the last completed value publication. Does
    /// not wait for an active writer. To accumulate a receipt use a record scope.
    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn current_type(&self, id: TypeId) -> Option<Arc<Type>> {
        let values = &self.state.stores.values;
        #[cfg(any(test, feature = "test-fixtures"))]
        if values.raw_fixture() {
            return self.types().get_shared(id);
        }
        values.type_record(id)
    }

    /// Look up an immutable constant from the last completed value publication
    /// without waiting for a writer or accumulating a receipt.
    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn current_constant(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        let values = &self.state.stores.values;
        #[cfg(any(test, feature = "test-fixtures"))]
        if values.raw_fixture() {
            return self.constants().get_shared(id);
        }
        values.constant_record(id)
    }

    /// The current record, including unfinished instances. No read is registered.
    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn current_aggregate(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregates().get(id).cloned()
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn types_mut(&self) -> TypeInternerWrite<'_> {
        TypeInternerWrite(self.write())
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn aggregates_mut(&self) -> AggregateStoreWrite<'_> {
        AggregateStoreWrite(self.write())
    }

    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn constants_mut(&self) -> ConstantInternerWrite<'_> {
        ConstantInternerWrite(self.write())
    }
}

impl Deref for SemanticStoresRead<'_> {
    type Target = SemanticSourceStores;

    fn deref(&self) -> &Self::Target {
        &self.0.stores
    }
}

impl<'a> SemanticRecords<'a> {
    pub(super) fn from_stores(
        stores: &'a SemanticSourceStores,
        owner: SemanticStoreOwnerId,
    ) -> Self {
        SemanticRecords {
            explicit_member_aggregate: None,
            backing: SemanticRecordsBacking::Stores(stores),
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            aggregates: Arc::new(Mutex::new(AggregateReadPins::default())),
            nominal_aggregates: Arc::new(Mutex::new(BTreeMap::new())),
            observation: None,
            owner,
        }
    }
}

impl SemanticStoresRead<'_> {
    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.1.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.1.universe
    }

    pub fn revision(&self) -> u64 {
        self.0.revision
    }

    /// Inspect records under this same lease without reacquiring the owner lock.
    pub fn records(&self) -> SemanticRecords<'_> {
        SemanticRecords::from_stores(self, self.owner_id())
    }

    pub fn authenticates(&self, receipt: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        authenticate_receipt(&self.0, self.1.owner, receipt)
    }

    pub fn snapshot(&self) -> SemanticStoresImage {
        snapshot_state(&self.0, self.1)
    }
}

impl Deref for SemanticStoresWrite<'_> {
    type Target = SemanticSourceStores;

    fn deref(&self) -> &Self::Target {
        &self.0.stores
    }
}

impl SemanticStoresWrite<'_> {
    pub fn intern_type(&mut self, ty: impl Into<crate::TypeInternInput>) -> TypeId {
        self.0.stores.types.intern(ty)
    }

    pub fn intern_constant(&mut self, value: ConstantValue) -> ConstId {
        self.0.stores.constants.intern(value)
    }

    pub fn aggregates_mut(&mut self) -> &mut AggregateStore {
        &mut self.0.stores.aggregates
    }

    /// Internal tests simulate broken store authority without making it part
    /// of the real write API, even when external test fixtures are enabled.
    #[cfg(test)]
    pub(crate) fn fixture_stores_mut(&mut self) -> &mut SemanticSourceStores {
        self.0.values.disable_for_fixture();
        &mut self.0.stores
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.1.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.1.universe
    }

    pub fn revision(&self) -> u64 {
        self.0.revision
    }

    pub fn authenticates(&self, receipt: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        authenticate_receipt(&self.0, self.1.owner, receipt)
    }

    /// Lend the write lease to an algorithm that appends values and builds
    /// aggregates together. Readers keep the same locked store cut; callers
    /// cannot replace either interner through these borrows.
    pub fn append_records(
        &mut self,
    ) -> (
        crate::TypeAppend<'_>,
        crate::ConstantAppend<'_>,
        &mut AggregateStore,
    ) {
        self.0.stores.append_records()
    }

    /// Capture this final write revision and release the lease.
    ///
    /// Subsequent mutations reacquire the owner and advance its revision.
    ///
    /// ```compile_fail
    /// # use jai_semantic_model::SemanticStoreOwner;
    /// let owner = SemanticStoreOwner::new();
    /// let stores = owner.write();
    /// let image = stores.snapshot();
    /// let _revision = stores.revision();
    /// ```
    pub fn snapshot(self) -> SemanticStoresImage {
        snapshot_state(&self.0, self.1)
    }
}

impl Deref for TypeInternerRead<'_> {
    type Target = TypeInterner;

    fn deref(&self) -> &Self::Target {
        &self.0.types
    }
}

impl Deref for AggregateStoreRead<'_> {
    type Target = AggregateStore;

    fn deref(&self) -> &Self::Target {
        &self.0.aggregates
    }
}

impl Deref for ConstantInternerRead<'_> {
    type Target = ConstantInterner;

    fn deref(&self) -> &Self::Target {
        &self.0.constants
    }
}

impl Deref for TypeInternerWrite<'_> {
    type Target = TypeInterner;

    fn deref(&self) -> &Self::Target {
        &self.0.types
    }
}

impl TypeInternerWrite<'_> {
    /// Append to the owner without granting replacement of its interner.
    pub fn intern(&mut self, ty: impl Into<crate::TypeInternInput>) -> TypeId {
        self.0.intern_type(ty)
    }
}

impl Deref for AggregateStoreWrite<'_> {
    type Target = AggregateStore;

    fn deref(&self) -> &Self::Target {
        &self.0.aggregates
    }
}

impl DerefMut for AggregateStoreWrite<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.aggregates_mut()
    }
}

impl Deref for ConstantInternerWrite<'_> {
    type Target = ConstantInterner;

    fn deref(&self) -> &Self::Target {
        &self.0.constants
    }
}

impl crate::ConstantAppendTarget for ConstantInternerWrite<'_> {
    fn append_constants(&mut self) -> crate::ConstantAppend<'_> {
        self.0.0.stores.constants.append_constants()
    }
}

impl ConstantInternerWrite<'_> {
    /// Append to the owner without granting replacement of its interner.
    pub fn intern(&mut self, value: ConstantValue) -> ConstId {
        self.0.intern_constant(value)
    }
}

impl Deref for StoreStateGuard<'_> {
    type Target = StoreState;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl DerefMut for StoreStateGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.wrote = true;
        &mut self.guard
    }
}

impl Drop for StoreStateGuard<'_> {
    fn drop(&mut self) {
        if self.wrote && !std::thread::panicking() {
            // Advance the read cut while the exclusive writer is still held.
            self.values.publish(&self.guard.stores);
        }
    }
}

impl std::fmt::Debug for SemanticStoreOwnerId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SemanticStoreOwnerId(<opaque>)")
    }
}

#[cfg(any(debug_assertions, test))]
impl Drop for SemanticStoreReentry {
    fn drop(&mut self) {
        HELD_SEMANTIC_STORE_OWNERS.with(|held| {
            let mut held = held.borrow_mut();
            if let Some(index) = held.iter().rposition(|(owner, _)| *owner == self.owner) {
                held.remove(index);
            } else {
                debug_assert!(false, "semantic store re-entry tracking lost its owner");
            }
        });
    }
}

impl Default for SemanticStoreOwner {
    fn default() -> Self {
        Self::new()
    }
}

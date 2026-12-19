use super::*;

/// Pinned source semantic records that authenticate one Type_Info root.
#[derive(Clone, Debug)]
pub struct SemanticTypeReceipt {
    owner: SemanticStoreOwnerId,
    universe: SemanticUniverseId,
    root: TypeId,
    facts: Arc<SemanticTypeFacts>,
}

#[derive(Debug)]
struct SemanticTypeFacts {
    types: Vec<(TypeId, Arc<Type>)>,
    aggregates: Vec<(AggregateId, Arc<AggregateDef>)>,
    constants: Vec<(ConstId, Arc<ConstantValue>)>,
    // Application inputs retain declaration identity, never member/layout authority.
    reflection_nominals: BTreeMap<AggregateId, Arc<AggregateDef>>,
    reflection_content: SourceReads,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A source record required by a Type_Info graph is absent from its owner.
#[derive(thiserror::Error)]
pub enum SemanticTypeReceiptError {
    #[error("type {} is absent from its source image", .0.0)]
    MissingType(TypeId),
    #[error("aggregate {} is absent from its source image", .0.0)]
    MissingAggregate(AggregateId),
    #[error("constant {0} is absent from its source image")]
    MissingConstant(ConstId),
}

impl SemanticTypeReceipt {
    pub(super) fn from_records_with_constants(
        owner: SemanticStoreOwnerId,
        universe: SemanticUniverseId,
        root: TypeId,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        mut type_record: impl FnMut(TypeId) -> Option<Arc<Type>>,
        mut aggregate_record: impl FnMut(AggregateId) -> Option<Arc<AggregateDef>>,
        mut constant_record: impl FnMut(ConstId) -> Option<Arc<ConstantValue>>,
    ) -> Result<Self, SemanticTypeReceiptError> {
        let mut type_ids = types.into_iter().collect::<std::collections::BTreeSet<_>>();
        type_ids.insert(root);
        let mut pinned_types = Vec::with_capacity(type_ids.len());
        let mut aggregate_ids = std::collections::BTreeSet::new();
        for id in type_ids {
            let record = type_record(id).ok_or(SemanticTypeReceiptError::MissingType(id))?;
            if let Type::Aggregate { definition, .. } = record.as_ref() {
                aggregate_ids.insert(*definition);
            }
            pinned_types.push((id, record));
        }
        let mut pinned_aggregates = Vec::with_capacity(aggregate_ids.len());
        for id in aggregate_ids {
            let record =
                aggregate_record(id).ok_or(SemanticTypeReceiptError::MissingAggregate(id))?;
            pinned_aggregates.push((id, record));
        }
        let pinned_constants = constants
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|id| {
                constant_record(id)
                    .map(|record| (id, record))
                    .ok_or(SemanticTypeReceiptError::MissingConstant(id))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            owner,
            universe,
            root,
            facts: Arc::new(SemanticTypeFacts {
                types: pinned_types,
                aggregates: pinned_aggregates,
                constants: pinned_constants,
                reflection_nominals: BTreeMap::new(),
                reflection_content: SourceReads::default(),
            }),
        })
    }

    pub(super) fn retain_reflection_value_inputs(
        &mut self,
        records: &SemanticRecords<'_>,
        roots: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<(), SemanticInputError> {
        let selected = records.selected_values(roots, constants)?;
        let Some(facts) = Arc::get_mut(&mut self.facts) else {
            unreachable!("reflection inputs are retained before publishing the receipt");
        };
        let more_types = prepare_record_pins(
            &facts.types,
            &selected.types,
            SemanticInputError::ChangedType,
        )?;
        let more_constants = prepare_record_pins(
            &facts.constants,
            &selected.constants,
            SemanticInputError::ChangedConstant,
        )?;
        facts.types.extend(more_types);
        facts.types.sort_unstable_by_key(|(id, _)| *id);
        facts.constants.extend(more_constants);
        facts.constants.sort_unstable_by_key(|(id, _)| *id);
        for (id, key, source) in selected.nominal_aggregates {
            let record = records
                .nominal_aggregate_record(id)
                .ok_or(SemanticInputError::MissingAggregate(id))?;
            if record.key != key || record.source != source {
                return Err(SemanticInputError::ChangedAggregateIdentity(id));
            }
            facts.reflection_nominals.insert(id, record);
        }
        Ok(())
    }

    pub(super) fn retain_reflection_content(
        &mut self,
        select: impl Fn(AggregateId, &Arc<AggregateDef>) -> Option<SourceRead>,
    ) {
        let facts = Arc::get_mut(&mut self.facts).expect("unpublished reflection facts");
        for (id, record) in &facts.aggregates {
            if let Some(read) = select(*id, record) {
                facts
                    .reflection_content
                    .insert(SourceReadKey::Content(*id), read);
            }
        }
    }

    pub(super) fn reflection_content(&self) -> &SourceReads {
        &self.facts.reflection_content
    }

    pub(super) fn reflection_nominals(&self) -> &BTreeMap<AggregateId, Arc<AggregateDef>> {
        &self.facts.reflection_nominals
    }

    fn authenticates_reflection_nominals(&self, records: &SemanticRecords<'_>) -> bool {
        self.reflection_nominals().iter().all(|(id, record)| {
            records
                .aggregate_identity(*id)
                .is_some_and(|(key, source)| key == record.key && source == record.source)
        })
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn root_type(&self) -> TypeId {
        self.root
    }

    pub fn types(&self) -> &[(TypeId, Arc<Type>)] {
        &self.facts.types
    }

    pub fn aggregates(&self) -> &[(AggregateId, Arc<AggregateDef>)] {
        &self.facts.aggregates
    }

    pub fn constants(&self) -> &[(ConstId, Arc<ConstantValue>)] {
        &self.facts.constants
    }

    pub fn same_identity(&self, other: &Self) -> bool {
        self.universe == other.universe
            && self.root == other.root
            && self.root_type_record().is_some_and(|left| {
                other
                    .root_type_record()
                    .is_some_and(|right| Arc::ptr_eq(left, right))
            })
            && match (self.root_aggregate_record(), other.root_aggregate_record()) {
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                (None, None) => true,
                _ => false,
            }
    }

    fn nominals_agree_with(&self, other: &Self) -> bool {
        self.reflection_nominals().iter().all(|(id, nominal)| {
            let agrees = |record: &AggregateDef| {
                nominal.key == record.key && nominal.source == record.source
            };
            other
                .reflection_nominals()
                .get(id)
                .is_none_or(|record| agrees(record))
                && other
                    .aggregates()
                    .binary_search_by_key(id, |(id, _)| *id)
                    .ok()
                    .is_none_or(|index| agrees(&other.aggregates()[index].1))
        })
    }

    pub fn compatible_facts(&self, other: &Self) -> bool {
        if !self.same_identity(other)
            || !self.nominals_agree_with(other)
            || !other.nominals_agree_with(self)
        {
            return false;
        }
        self.types().iter().all(|(id, record)| {
            other
                .types()
                .iter()
                .find(|(candidate, _)| candidate == id)
                .is_none_or(|(_, other)| Arc::ptr_eq(record, other))
        }) && self.aggregates().iter().all(|(id, record)| {
            other
                .aggregates()
                .iter()
                .find(|(candidate, _)| candidate == id)
                .is_none_or(|(_, other)| Arc::ptr_eq(record, other))
        }) && self.constants().iter().all(|(id, record)| {
            other
                .constants()
                .iter()
                .find(|(candidate, _)| candidate == id)
                .is_none_or(|(_, other)| Arc::ptr_eq(record, other))
        })
    }

    pub fn same_facts(&self, other: &Self) -> bool {
        fn same_records<K: Eq, T>(left: &[(K, Arc<T>)], right: &[(K, Arc<T>)]) -> bool {
            left.len() == right.len()
                && left.iter().all(|(id, record)| {
                    right
                        .iter()
                        .find(|(candidate, _)| candidate == id)
                        .is_some_and(|(_, other)| Arc::ptr_eq(record, other))
                })
        }
        self.owner == other.owner
            && self.same_identity(other)
            && same_records(self.types(), other.types())
            && same_records(self.aggregates(), other.aggregates())
            && same_records(self.constants(), other.constants())
            && self.reflection_nominals().len() == other.reflection_nominals().len()
            && self
                .reflection_nominals()
                .keys()
                .eq(other.reflection_nominals().keys())
            && self.nominals_agree_with(other)
            && other.nominals_agree_with(self)
            && self.reflection_content().len() == other.reflection_content().len()
            && self.reflection_content().iter().all(|(key, selected)| {
                other
                    .reflection_content()
                    .get(key)
                    .is_some_and(|other| selected.same_facet(other))
            })
    }

    fn root_type_record(&self) -> Option<&Arc<Type>> {
        self.types()
            .iter()
            .find_map(|(id, record)| (*id == self.root).then_some(record))
    }

    fn root_aggregate_record(&self) -> Option<&Arc<AggregateDef>> {
        let Type::Aggregate { definition, .. } = self.root_type_record()?.as_ref() else {
            return None;
        };
        self.aggregates()
            .iter()
            .find_map(|(id, record)| (*id == *definition).then_some(record))
    }

    /// Keep only the immutable operands actually embedded in the emitted
    /// descriptor. Neither its checked layouts nor other available fields are
    /// new reads by the caller that stores the handle.
    pub(crate) fn emitted_values(
        &self,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        fn pin<K: Ord, V>(records: &[(K, Arc<V>)], key: K) -> Option<Arc<V>> {
            let index = records.binary_search_by(|(id, _)| id.cmp(&key)).ok()?;
            Some(Arc::clone(&records[index].1))
        }
        SemanticInputReceipt::from_value_roots(
            self.owner,
            None,
            types,
            constants,
            |id| pin(self.types(), id),
            |id| pin(self.constants(), id),
        )
    }

    pub fn authenticates_constants(&self, constants: &ConstantInterner) -> bool {
        self.constants().iter().all(|(id, expected)| {
            constants
                .get_shared(*id)
                .is_some_and(|actual| Arc::ptr_eq(&actual, expected))
        })
    }

    /// Sufficient for reuse after the current closure is independently certified.
    /// A detached builder has no live Content writer to authenticate.
    pub(crate) fn matches_builder(&self, construction: &SemanticConstruction<'_>) -> bool {
        let SemanticConstructionBacking::Builder(builder) = &construction.backing else {
            return false;
        };
        self.reflection_content().is_empty()
            && self
                .authenticate_source_stores(builder.owner, builder.universe, &builder.stores)
                .is_ok()
            && self.reflection_nominals().iter().all(|(&id, nominal)| {
                builder.stores.aggregates.get(id).is_some_and(|record| {
                    record.key == nominal.key && record.source == nominal.source
                })
            })
    }

    pub fn authenticates_stores(&self, image: &SemanticStoresImage) -> bool {
        self.authenticate_source_stores(image.owner, image.universe, &image.stores)
            .is_ok()
            && (self.reflection_nominals().is_empty()
                || self.authenticates_reflection_nominals(&image.records()))
    }

    pub fn authenticates(&self, owner: &SemanticStoreOwner) -> bool {
        let stores = owner.read();
        let valid = self
            .authenticate_source_stores(stores.owner_id(), stores.universe_id(), &stores)
            .is_ok();
        drop(stores);
        valid
            && (self.reflection_nominals().is_empty()
                || self.authenticates_reflection_nominals(&owner.records()))
    }

    pub(super) fn authenticate_source_stores(
        &self,
        owner: SemanticStoreOwnerId,
        universe: SemanticUniverseId,
        stores: &SemanticSourceStores,
    ) -> Result<(), SemanticInputError> {
        if self.owner != owner || self.universe != universe {
            return Err(SemanticInputError::DifferentOwner);
        }
        for (id, expected) in self.types() {
            let actual = stores
                .types
                .get_shared(*id)
                .ok_or(SemanticInputError::MissingType(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, expected) in self.aggregates() {
            let actual = stores
                .aggregates
                .get(*id)
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if !Arc::ptr_eq(actual, expected) {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        for (id, expected) in self.constants() {
            let actual = stores
                .constants
                .get_shared(*id)
                .ok_or(SemanticInputError::MissingConstant(*id))?;
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reflection_receipts_compare_nominal_source_without_promoting_layout() {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let root = stores
            .types
            .intern(Type::Primitive(crate::PrimitiveType::S32));
        let id = stores.aggregates.declare(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Nominal_Receiver".into(),
            source_fingerprint: 5,
        });
        let shell = stores.aggregates.get(id).unwrap().clone();
        let equivalent = Arc::new(shell.as_ref().clone());
        let mut unrelated = shell.as_ref().clone();
        unrelated.source = Some(crate::AggregateSourceId::new(
            7,
            jai_base::TextRange::new(5, 8),
        ));
        let unrelated = Arc::new(unrelated);
        let construction = stores.construction();
        let make = |nominal: Option<Arc<AggregateDef>>, physical: Option<Arc<AggregateDef>>| {
            let mut receipt = construction
                .type_receipt_with_constants(root, [], [])
                .unwrap();
            let facts = Arc::get_mut(&mut receipt.facts).unwrap();
            facts
                .reflection_nominals
                .extend(nominal.map(|nominal| (id, nominal)));
            facts
                .aggregates
                .extend(physical.map(|physical| (id, physical)));
            receipt
        };
        let original = make(Some(Arc::clone(&shell)), None);
        let same_identity = make(Some(Arc::clone(&equivalent)), None);
        let conflicting = make(Some(Arc::clone(&unrelated)), None);
        let physical = make(None, Some(shell));
        let equal_but_different_physical = make(None, Some(equivalent));
        let conflicting_physical = make(None, Some(unrelated));
        let empty = make(None, None);
        assert!(original.same_facts(&same_identity));
        assert!(original.compatible_facts(&same_identity));
        assert!(!original.same_facts(&conflicting));
        assert!(!original.compatible_facts(&conflicting));
        assert!(!original.same_facts(&empty));
        assert!(original.compatible_facts(&empty));
        assert!(!original.same_facts(&physical));
        assert!(original.compatible_facts(&physical) && physical.compatible_facts(&original));
        assert!(!original.compatible_facts(&conflicting_physical));
        assert!(!conflicting_physical.compatible_facts(&original));
        assert!(!physical.compatible_facts(&equal_but_different_physical));
    }
}

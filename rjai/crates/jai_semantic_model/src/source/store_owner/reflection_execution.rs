//! Selected reflection facts supplied to an executable metadata walk.

use super::*;

/// Index issuer records reached while closing an executable's metadata.
/// The caller's projection remains authoritative when it has a record; a
/// reflection issuer may supply an absent record but cannot replace one.
pub struct ReflectionExecutionInputs<'caller, 'image> {
    caller: &'caller SemanticImageRecords<'image>,
    types: BTreeMap<TypeId, Arc<Type>>,
    constants: BTreeMap<ConstId, Arc<ConstantValue>>,
    aggregates: BTreeMap<AggregateId, Arc<AggregateDef>>,
    nominals: BTreeMap<AggregateId, (AggregateKey, Option<crate::AggregateSourceId>)>,
}

impl<'caller, 'image> ReflectionExecutionInputs<'caller, 'image> {
    /// Bind collection to one frozen caller projection.
    pub fn new(caller: &'caller SemanticImageRecords<'image>) -> Self {
        Self {
            caller,
            types: BTreeMap::new(),
            constants: BTreeMap::new(),
            aggregates: BTreeMap::new(),
            nominals: BTreeMap::new(),
        }
    }

    /// Authenticate one reached source reference against its issuer and the
    /// caller's records, retaining absent facts for the rest of the walk.
    /// A descriptive request contributes aggregate identities, not physical
    /// contents. After a refusal the caller must discard the batch.
    pub fn select(
        &mut self,
        source: SemanticTypeReference,
        issuer: &SemanticTypeReceipt,
        concrete: bool,
    ) -> Result<(), SemanticInputError> {
        let caller = self.caller;
        if source.owner() != caller.owner_id()
            || issuer.owner_id() != caller.owner_id()
            || issuer.universe_id() != caller.universe_id()
        {
            return Err(SemanticInputError::DifferentOwner);
        }
        let root = source.type_id();
        let record = issuer
            .types()
            .binary_search_by_key(&root, |(id, _)| *id)
            .ok()
            .map(|index| &issuer.types()[index].1)
            .ok_or(SemanticInputError::MissingType(root))?;
        if issuer.root_type() != root
            || SemanticTypeDenotation::from_record(caller.owner_id(), record) != source.denotation()
        {
            return Err(SemanticInputError::ChangedType(root));
        }
        self.select_value_records(issuer.types(), issuer.constants())?;
        for record in issuer.reflection_nominals().values() {
            self.select_nominal(record)?;
        }
        for (id, record) in issuer.aggregates() {
            self.select_nominal(record)?;
            if concrete
                && (record.source.is_none() || record.type_info_constructor_shape().is_none())
            {
                insert(
                    &mut self.aggregates,
                    *id,
                    record,
                    caller.aggregate_record(*id),
                    SemanticInputError::ChangedAggregate,
                )?;
            }
        }
        Ok(())
    }

    fn select_value_records(
        &mut self,
        types: &[(TypeId, Arc<Type>)],
        constants: &[(ConstId, Arc<ConstantValue>)],
    ) -> Result<(), SemanticInputError> {
        for (id, record) in types {
            insert(
                &mut self.types,
                *id,
                record,
                self.caller.type_record(*id),
                SemanticInputError::ChangedType,
            )?;
        }
        for (id, record) in constants {
            insert(
                &mut self.constants,
                *id,
                record,
                self.caller.constant_record(*id),
                SemanticInputError::ChangedConstant,
            )?;
        }
        Ok(())
    }

    /// Close the reached descriptor’s declaration operands from each declaration’s
    /// own consumer receipt. Neither producer-local IDs nor physical member
    /// records transfer through these value edges.
    pub fn select_declaration_operands(
        &mut self,
        inputs: &crate::TypeInfoGenerationInputs,
    ) -> Result<(), SemanticInputError> {
        for (receipt, ty, operand) in inputs.declaration_operands() {
            if receipt.owner_id() != self.caller.owner_id() {
                return Err(SemanticInputError::DifferentOwner);
            }
            let (other_type, constant) = match operand {
                Some(crate::ConstantReference::Type(id)) => (Some(id), None),
                Some(crate::ConstantReference::Constant(id)) => (None, Some(id)),
                None => (None, None),
            };
            let values = SemanticInputReceipt::from_value_roots(
                receipt.owner_id(),
                None,
                std::iter::once(ty).chain(other_type),
                constant,
                |id| pin(&receipt.types, id),
                |id| pin(&receipt.constants, id),
            )?;
            self.select_value_records(&values.types, &values.constants)?;
            for (_, record) in &values.types {
                if let Type::Aggregate { definition, .. } = record.as_ref() {
                    if let Ok(index) = receipt
                        .nominal_aggregates
                        .binary_search_by_key(definition, |(id, ..)| *id)
                    {
                        let (id, key, source) = &receipt.nominal_aggregates[index];
                        self.select_identity(*id, (key.clone(), *source))?;
                    } else if let Some(aggregate) = pin(&receipt.aggregates, *definition) {
                        self.select_nominal(&aggregate)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn select_nominal(&mut self, record: &AggregateDef) -> Result<(), SemanticInputError> {
        self.select_identity(record.id, (record.key.clone(), record.source))
    }

    fn select_identity(
        &mut self,
        id: AggregateId,
        identity: (AggregateKey, Option<crate::AggregateSourceId>),
    ) -> Result<(), SemanticInputError> {
        if self
            .caller
            .aggregate_identity(id)
            .is_some_and(|actual| actual != identity)
            || self
                .nominals
                .get(&id)
                .is_some_and(|actual| *actual != identity)
        {
            return Err(SemanticInputError::ChangedAggregateIdentity(id));
        }
        self.nominals.entry(id).or_insert(identity);
        Ok(())
    }

    /// A type already authenticated through a reached reflection edge.
    pub fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.types.get(&id).cloned()
    }

    /// A constant already authenticated through a reached reflection edge.
    pub fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        self.constants.get(&id).cloned()
    }

    /// Physical contents, never a proof-only constructor.
    pub fn aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregates.get(&id).cloned()
    }

    /// Whether reflection selected the identity without needing its contents.
    pub fn contains_nominal(&self, id: AggregateId) -> bool {
        self.nominals.contains_key(&id)
    }

    /// Transfer the batch into frozen admission; no graph or store reconstruction.
    pub fn into_receipt(mut self) -> Option<SemanticInputReceipt> {
        self.nominals
            .retain(|id, _| !self.aggregates.contains_key(id));
        (!self.types.is_empty()).then(|| SemanticInputReceipt {
            owner: self.caller.owner_id(),
            image_revision: None,
            types: self.types.into_iter().collect(),
            constants: self.constants.into_iter().collect(),
            aggregates: self.aggregates.into_iter().collect(),
            nominal_aggregates: self
                .nominals
                .into_iter()
                .map(|(id, (key, source))| (id, key, source))
                .collect(),
            source_members: SourceReads::default(),
        })
    }
}

fn pin<K: Ord, V>(records: &[(K, Arc<V>)], key: K) -> Option<Arc<V>> {
    let index = records.binary_search_by(|(id, _)| id.cmp(&key)).ok()?;
    Some(Arc::clone(&records[index].1))
}

fn insert<K: Ord + Copy, V>(
    index: &mut BTreeMap<K, Arc<V>>,
    id: K,
    record: &Arc<V>,
    caller: Option<Arc<V>>,
    changed: impl FnOnce(K) -> SemanticInputError,
) -> Result<(), SemanticInputError> {
    if caller
        .as_ref()
        .is_some_and(|actual| !Arc::ptr_eq(actual, record))
        || index
            .get(&id)
            .is_some_and(|actual| !Arc::ptr_eq(actual, record))
    {
        return Err(changed(id));
    }
    index.entry(id).or_insert_with(|| Arc::clone(record));
    Ok(())
}

#[cfg(test)]
mod tests;

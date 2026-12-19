//! Close an issued provider’s source facts over their actual type, value and aggregate records.

use super::*;
use crate::{SemanticSource, SemanticSourceImageError};

impl SemanticStoreOwner {
    /// Initial providers start with canonical primitives; successors retain their
    /// predecessor as well. Neither imports unrelated live-store reservations.
    pub(in crate::source) fn provider_image(
        &self,
        previous: Option<&SemanticStoresImage>,
        facts: &SemanticSource,
        extra_types: impl IntoIterator<Item = TypeId>,
        extra_values: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticStoresImage, SemanticSourceImageError> {
        let bad = |cause: SemanticInputError| {
            SemanticSourceImageError::Invalid(format!("provider source roots refused: {cause:?}"))
        };
        let current = self.read();
        let mut types = BTreeMap::new();
        let mut values = BTreeMap::new();
        let mut aggregates = BTreeMap::new();
        if let Some(previous) = previous {
            if !self.matches_image(previous) {
                return Err(bad(SemanticInputError::DifferentOwner));
            }
            types.extend(previous.types().iter().filter_map(|(id, _)| {
                previous
                    .image_records()
                    .type_record(id)
                    .map(|record| (id, record))
            }));
            values.extend(
                previous
                    .constants()
                    .interned_records()
                    .map(|(id, value)| (id, Arc::clone(value))),
            );
            aggregates.extend(
                previous
                    .aggregates()
                    .iter()
                    .map(|record| (record.id, Arc::clone(record))),
            );
        } else {
            for ty in TypeInterner::builtin_types() {
                if let Some(id) = current.types.find(&ty) {
                    types.insert(
                        id,
                        current
                            .types
                            .get_shared(id)
                            .expect("canonical primitive record"),
                    );
                }
            }
        }
        let mut type_roots = extra_types
            .into_iter()
            .chain(facts.declarations.iter().filter_map(|row| row.ty))
            .chain(
                facts
                    .installed_type_bindings
                    .values()
                    .map(|binding| binding.type_id),
            )
            .collect::<Vec<_>>();
        let mut value_roots = extra_values
            .into_iter()
            .chain(facts.declarations.iter().filter_map(|row| row.value))
            .chain(facts.constant_environment.values())
            .collect::<Vec<_>>();
        let mut aggregate_roots = facts
            .compiler_installed_aggregates
            .iter()
            .copied()
            .collect::<Vec<_>>();
        let mut seen = BTreeSet::new();
        let mut unfinished = BTreeMap::new();
        loop {
            let mut aggregate_types = Vec::new();
            value_inputs::collect_selected_value_records(
                type_roots.drain(..),
                value_roots
                    .drain(..)
                    .filter(|id| id.interned_index().is_some()),
                |id| {
                    let record = current
                        .types
                        .get_shared(id)
                        .or_else(|| types.get(&id).cloned())?;
                    if let Type::Aggregate { definition, .. } = record.as_ref() {
                        aggregate_types.push((id, *definition));
                    }
                    types.insert(id, Arc::clone(&record));
                    Some(record)
                },
                |id| {
                    let record = current
                        .constants
                        .get_shared(id)
                        .or_else(|| values.get(&id).cloned())?;
                    values.insert(id, Arc::clone(&record));
                    Some(record)
                },
            )
            .map_err(bad)?;
            for (ty, definition) in aggregate_types {
                if current.aggregates.get(definition).is_some_and(|record| {
                    matches!(
                        record.instance_state(),
                        Some(crate::AggregateInstanceState::Constructing(_))
                    )
                }) {
                    unfinished.entry(definition).or_insert(ty);
                    continue;
                }
                aggregate_roots.push(definition);
            }
            for id in std::mem::take(&mut aggregate_roots) {
                if unfinished.contains_key(&id) || !seen.insert(id) {
                    continue;
                }
                let record = current
                    .aggregates
                    .get(id)
                    .cloned()
                    .or_else(|| aggregates.get(&id).cloned())
                    .ok_or_else(|| bad(SemanticInputError::MissingAggregate(id)))?;
                if matches!(
                    record.instance_state(),
                    Some(crate::AggregateInstanceState::Constructing(_))
                ) {
                    return Err(bad(SemanticInputError::MemberProductUnavailable {
                        aggregate: id,
                        error: crate::MemberProductUnavailable::Pending,
                    }));
                }
                aggregate_roots.extend(record.template);
                record.visit_metadata_inputs(|input| match input {
                    crate::ConstantReference::Type(ty) => type_roots.push(ty),
                    crate::ConstantReference::Constant(value) => value_roots.push(value),
                });
                aggregates.insert(id, record);
            }
            if type_roots.is_empty() && value_roots.is_empty() && aggregate_roots.is_empty() {
                break;
            }
        }
        // Report all currently reachable reservations together. Their completed
        // fields can expose further dependencies, so publication still verifies the result.
        let mut pending = unfinished.into_iter().map(|(id, ty)| (ty, id));
        if let Some((type_id, aggregate_id)) = pending.next() {
            return Err(SemanticSourceImageError::ConstructingAggregateType {
                type_id,
                aggregate_id,
                additional: pending.collect(),
            });
        }
        Ok(SemanticStoresImage {
            owner: current.owner_id(),
            universe: current.universe_id(),
            revision: jai_base::next_revision(),
            stores: Arc::new(SemanticSourceStores {
                types: TypeInterner::from_selected_records(types),
                constants: ConstantInterner::from_selected_records(values),
                aggregates: AggregateStore::from_selected_records(aggregates, &current.aggregates),
            }),
            construction: None,
            reflection_nominals: Arc::default(),
        })
    }
}

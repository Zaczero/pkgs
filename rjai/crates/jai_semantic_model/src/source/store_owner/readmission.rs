use super::*;

impl SemanticConstruction<'_> {
    /// Authenticate an original frozen-image receipt in its detached builder.
    ///
    /// The receipt keeps its original owner and image revision. This also
    /// supports importing original values into a selected execution image.
    /// Receipts from another owner or revision are refused without admission.
    pub fn authenticate_derived_receipt(
        &self,
        selected: &SemanticInputReceipt,
    ) -> Result<(), SemanticInputError> {
        let SemanticConstructionBacking::Builder(builder) = &self.backing else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let source = builder
            .source
            .as_ref()
            .ok_or(SemanticInputError::NotImageConstruction)?;
        if selected.owner != source.owner || selected.image_revision != Some(source.revision) {
            return Err(SemanticInputError::NotImageConstruction);
        }
        if source.image_records().authenticates(selected).is_err()
            && source
                .construction
                .as_ref()
                .is_none_or(|image| image.authenticates(selected).is_err())
        {
            return Err(SemanticInputError::NotImageConstruction);
        }
        let records = builder.records();
        for (id, expected) in &selected.types {
            if records
                .type_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::NotImageConstruction);
            }
        }
        for (id, expected) in &selected.constants {
            if records
                .constant_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::NotImageConstruction);
            }
        }
        for (id, expected) in &selected.aggregates {
            if records
                .aggregate_record(*id)
                .is_none_or(|actual| !Arc::ptr_eq(&actual, expected))
            {
                return Err(SemanticInputError::NotImageConstruction);
            }
        }
        for (id, key, aggregate_source) in &selected.nominal_aggregates {
            if records.aggregate_identity(*id).as_ref() != Some(&(key.clone(), *aggregate_source)) {
                return Err(SemanticInputError::NotImageConstruction);
            }
        }
        Ok(())
    }

    /// Admit selected receipts without replacing their original provenance.
    ///
    /// Image-backed constructions commit their prepared admission. A detached
    /// builder authenticates each receipt against its frozen source; this
    /// path is also used when imports admit original values into an execution
    /// image. Any refusal leaves the construction unchanged.
    pub fn admit_selected_receipts<'selected>(
        &self,
        selected: impl IntoIterator<Item = &'selected SemanticInputReceipt>,
    ) -> Result<(), SemanticInputError> {
        let selected = selected.into_iter().collect::<Vec<_>>();
        match self.prepare_selected_receipts(selected.iter().copied()) {
            Ok(prepared) => {
                prepared.commit();
                Ok(())
            },
            Err(SemanticInputError::NotImageConstruction) => selected
                .into_iter()
                .try_for_each(|receipt| self.authenticate_derived_receipt(receipt)),
            Err(error) => Err(error),
        }
    }

    /// Issue this image's receipt for unchanged inputs of a previous image.
    pub fn readmit_inputs(
        &self,
        previous: &SemanticConstruction<'_>,
        selected: &SemanticInputReceipt,
    ) -> Result<SemanticInputReceipt, SemanticInputError> {
        if !matches!(self.backing, SemanticConstructionBacking::Image { .. })
            || !matches!(previous.backing, SemanticConstructionBacking::Image { .. })
        {
            return Err(SemanticInputError::NotImageConstruction);
        }
        previous.authenticates(selected)?;
        let mut selected = selected.clone();
        if self.owner != selected.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if !selected.source_members.is_empty() {
            let SemanticConstructionBacking::Image {
                source,
                member_facets,
                ..
            } = &self.backing
            else {
                unreachable!("image construction checked above");
            };
            let facets = member_facets
                .lock()
                .expect("construction member facets were poisoned");
            selected.source_members.refresh_for_image(source, &facets)?;
        }
        let records = self.records();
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
        for (id, expected) in &selected.aggregates {
            let source_content = match selected.source_members.get(&SourceReadKey::Content(*id)) {
                Some(SourceRead::Content(content))
                    if content.is_committed() && content.aggregate_id() == *id =>
                {
                    Some(Arc::clone(content.definition()))
                },
                _ => None,
            };
            let Some(actual) = source_content.or_else(|| records.finalized_aggregate_record(*id))
            else {
                return Err(SemanticInputError::MissingAggregate(*id));
            };
            if !Arc::ptr_eq(&actual, expected) {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        for (id, key, source) in &selected.nominal_aggregates {
            let (actual_key, actual_source) = records
                .aggregate_identity(*id)
                .ok_or(SemanticInputError::MissingAggregate(*id))?;
            if &actual_key != key || actual_source != *source {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        let mut pins = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        let prepared =
            source_members::prepare_source_reads(&pins.source, &selected.source_members)?;
        if !prepared.removals.is_empty() || !prepared.additions.is_empty() {
            for key in prepared.removals {
                pins.source.remove(&key);
            }
            pins.source.extend(prepared.additions);
        }
        drop(pins);
        Ok(records.input_receipt())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publish_record(owner: &SemanticStoreOwner) -> AggregateId {
        let ty = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
        let mut draft = owner
            .reserve_aggregate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "Record".into(),
                source_fingerprint: 991,
            })
            .expect("reserve record");
        let id = draft.id();
        let definition = draft.definition_mut();
        definition.source_complete = true;
        crate::append_test_field(
            definition,
            ("value".into(), crate::default_field(ty), Vec::new()),
        );
        draft
            .publish(owner.records().input_receipt())
            .expect("publish record");
        id
    }

    #[test]
    fn derived_builder_accepts_only_its_frozen_image_receipt() {
        let owner = SemanticStoreOwner::new();
        let id = publish_record(&owner);
        let element = owner.intern_type(Type::Primitive(crate::PrimitiveType::U64));
        let existing_type = Type::FixedArray {
            element,
            length: 19,
        };
        let existing_type_id = owner.intern_type(existing_type.clone());
        let existing_value = ConstantValue::Integer(73.into());
        let existing_value_id = owner.intern_constant(existing_value.clone());
        let source = Arc::new(owner.snapshot());
        let original = owner.construction_for_image(Arc::clone(&source)).unwrap();
        let selected = original.records();
        let expected = selected.aggregate_record(id).unwrap();
        let receipt = selected.input_receipt();

        let mut builder = SemanticStoresBuilder::from_image(Arc::clone(&source));
        assert_ne!(builder.owner_id(), source.owner_id());
        assert_eq!(builder.universe_id(), source.universe_id());
        assert_eq!(builder.types.intern(existing_type), existing_type_id);
        assert_eq!(builder.constants.intern(existing_value), existing_value_id);
        let builder_only_type = Type::FixedArray {
            element,
            length: 23,
        };
        let builder_only_value = ConstantValue::Integer(91.into());
        let builder_only_type_id = builder.types.intern(builder_only_type.clone());
        let builder_only_value_id = builder.constants.intern(builder_only_value.clone());
        assert_eq!(
            builder.types.get(builder_only_type_id),
            Some(&builder_only_type)
        );
        assert_eq!(
            builder.constants.get(builder_only_value_id),
            Some(&builder_only_value)
        );
        assert!(source.types().get(builder_only_type_id).is_none());
        assert!(source.constants().get(builder_only_value_id).is_none());
        let derived = builder.construction();
        derived.authenticate_derived_receipt(&receipt).unwrap();
        derived.admit_selected_receipts([&receipt]).unwrap();
        derived.authenticates(&receipt).unwrap();
        assert!(Arc::ptr_eq(
            &derived.records().aggregate_record(id).unwrap(),
            &expected
        ));

        owner.intern_type(Type::FixedArray {
            element,
            length: 37,
        });
        let later = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let stale = later.records();
        stale.aggregate_record(id).unwrap();
        assert_eq!(
            derived.authenticate_derived_receipt(&stale.input_receipt()),
            Err(SemanticInputError::NotImageConstruction)
        );

        let foreign = SemanticStoreOwner::new();
        let foreign_id = publish_record(&foreign);
        let foreign_image = foreign
            .construction_for_image(Arc::new(foreign.snapshot()))
            .unwrap();
        let foreign_records = foreign_image.records();
        foreign_records.aggregate_record(foreign_id).unwrap();
        assert_eq!(
            derived.authenticate_derived_receipt(&foreign_records.input_receipt()),
            Err(SemanticInputError::NotImageConstruction)
        );
    }

    #[test]
    fn unchanged_pins_readmit_without_allowing_cross_image_merge() {
        let owner = SemanticStoreOwner::new();
        let id = publish_record(&owner);
        let previous = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .expect("previous image");
        let records = previous.records();
        let original = records.aggregate_record(id).expect("original record");
        let selected = records.input_receipt();
        owner.intern_type(Type::Primitive(crate::PrimitiveType::U64));
        owner.intern_constant(ConstantValue::Integer(73.into()));
        let mut unrelated = owner
            .reserve_aggregate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "Unrelated".into(),
                source_fingerprint: 992,
            })
            .expect("unrelated record");
        unrelated.definition_mut().source_complete = true;
        unrelated
            .publish(owner.records().input_receipt())
            .expect("publish unrelated record");
        let next = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .expect("next image");
        let mut next_receipt = next.records().input_receipt();
        assert_eq!(
            next_receipt.merge_selected(&selected),
            Err(SemanticInputError::DifferentImage)
        );
        let admitted = next
            .readmit_inputs(&previous, &selected)
            .expect("unchanged pins");
        next.authenticates(&admitted).expect("new receipt");
        assert_eq!(
            previous.authenticates(&admitted),
            Err(SemanticInputError::DifferentImage)
        );
        assert!(Arc::ptr_eq(
            &original,
            &previous
                .records()
                .aggregate_record(id)
                .expect("retained record")
        ));
        assert!(Arc::ptr_eq(
            &original,
            &next.records().aggregate_record(id).expect("new record")
        ));
    }

    #[test]
    fn changed_pins_refuse_carry_and_leave_new_pure_reads_independent() {
        let owner = SemanticStoreOwner::new();
        let id = publish_record(&owner);
        let previous = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .expect("previous image");
        let records = previous.records();
        let original = records.aggregate_record(id).expect("original record");
        let selected = records.input_receipt();
        let replacement_type = owner.intern_type(Type::Primitive(crate::PrimitiveType::U64));
        let mut replacement = original.as_ref().clone();
        let identity = replacement.template_fields().unwrap().members()[0].identity;
        replacement
            .set_template_field_type(identity, replacement_type)
            .unwrap();
        owner.aggregates_mut().restore(id, Arc::new(replacement));
        let next = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .expect("next image");
        let mut next_receipt = next.records().input_receipt();
        assert_eq!(
            next_receipt.merge_selected(&selected),
            Err(SemanticInputError::DifferentImage)
        );
        assert!(matches!(
            next.readmit_inputs(&previous, &selected),
            Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
        ));
        let fresh = next.records();
        let changed = fresh.aggregate_record(id).expect("fresh pure read");
        assert_eq!(
            changed.field_member_at(0).unwrap().unwrap().ty(),
            Some(replacement_type)
        );
        assert!(!Arc::ptr_eq(&original, &changed));
        next.authenticates(&fresh.input_receipt())
            .expect("fresh receipt");
        assert!(Arc::ptr_eq(
            &original,
            &previous
                .records()
                .aggregate_record(id)
                .expect("old waiting image")
        ));
        assert_ne!(
            original.field_member_at(0).unwrap().unwrap().ty(),
            changed.field_member_at(0).unwrap().unwrap().ty()
        );
    }
}

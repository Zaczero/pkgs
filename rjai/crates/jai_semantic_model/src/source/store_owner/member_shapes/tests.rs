//! Candidate reads preserve the issued selection without publishing its defaults.

use jai_base::TextRange;

use super::*;
use crate::{AggregateKind, AggregateSourceId, PrimitiveType};

fn template_fields(definition: &AggregateDef) -> crate::CompletedMembers<crate::FieldSpec> {
    definition
        .template_fields()
        .unwrap()
        .try_map_records(|member| Ok::<_, std::convert::Infallible>(member.payload.clone()))
        .unwrap()
}

fn source_shape(owner: &SemanticStoreOwner) -> (SelectedMemberShape, TypeId) {
    source_shape_named(owner, "Context", 64993)
}

fn source_shape_named(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
) -> (SelectedMemberShape, TypeId) {
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    draft.set_source(AggregateSourceId::new(fingerprint, TextRange::new(0, 80)));
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    crate::append_test_field(
        draft.definition_mut(),
        ("seed".into(), crate::default_field(scalar), Vec::new()),
    );
    draft.definition_mut().source_complete = true;
    let draft_id = draft.id();
    let ty = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: Vec::new(),
    });
    draft.publish(owner.records().input_receipt()).unwrap();
    let inputs = owner.records().selected_values([ty, scalar], []).unwrap();
    let writer = owner.edit_source_members(draft_id, &inputs).unwrap();
    (writer.selected_member_shape(ty, &inputs).unwrap(), scalar)
}

#[test]
fn composed_defaults_publish_without_editing_the_completed_source_on_refusal() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let mut definition = source.definition().as_ref().clone();
    crate::append_test_field(
        &mut definition,
        (
            "contributed".into(),
            crate::default_field(scalar),
            Vec::new(),
        ),
    );
    let inputs = owner.records().selected_values([scalar], []).unwrap();
    let mut builder = owner.compose_member_shape(&source).unwrap();
    builder.set_template_fields(
        definition
            .template_fields()
            .unwrap()
            .try_map_records(|member| Ok::<_, std::convert::Infallible>(member.payload.clone()))
            .unwrap(),
    );
    let shape = builder.finish([&inputs]).unwrap();
    let mut completed = shape.definition().as_ref().clone();
    completed.source_complete = true;
    let completed = Arc::new(completed);
    let id = completed.id;
    let original = owner.records().aggregate_record(id).unwrap();
    let revision = owner.snapshot().revision();
    let finalized = std::cell::Cell::new(false);
    assert!(matches!(
        owner.publish_composed_members(
            &shape,
            Arc::clone(&completed),
            || Err::<(), _>("adjacent facet refused"),
            |_, _| finalized.set(true)
        ),
        Err(MemberCompositionPublicationError::Adjacent(
            "adjacent facet refused"
        ))
    ));
    assert!(!finalized.get());
    assert!(Arc::ptr_eq(
        &original,
        &owner.records().aggregate_record(id).unwrap()
    ));
    assert_eq!(owner.snapshot().revision(), revision);
    assert!(
        owner.write().aggregates_mut().get_mut(id).is_err(),
        "ordinary completed-source mutation must remain forbidden"
    );

    let issued = std::cell::OnceCell::new();
    let selected = owner
        .publish_composed_members(
            &shape,
            Arc::clone(&completed),
            || Ok::<_, ()>(47),
            |proof, result| {
                assert_eq!(*result, 47);
                issued.set(proof).unwrap();
                finalized.set(true);
            },
        )
        .unwrap();
    assert_eq!(selected, 47);
    assert!(finalized.get());
    assert!(Arc::ptr_eq(
        &completed,
        &owner.records().aggregate_record(id).unwrap()
    ));
    assert!(!Arc::ptr_eq(&original, &completed));
    assert_eq!(original.template_fields().unwrap().members().len(), 1);
    assert_eq!(completed.template_fields().unwrap().members().len(), 2);
    let proof = issued.get().unwrap();
    assert!(proof.completes(&shape));
    assert!(Arc::ptr_eq(proof.definition(), &completed));
    let mut unrelated = shape.clone();
    unrelated.definition = Arc::new(shape.definition().as_ref().clone());
    assert!(!proof.completes(&unrelated));
    let revision = owner.snapshot().revision();
    owner
        .publish_composed_members(
            &shape,
            Arc::clone(&completed),
            || Ok::<_, ()>(()),
            |_, _| {},
        )
        .unwrap();
    assert_eq!(
        owner.snapshot().revision(),
        revision,
        "unchanged publication must share its record"
    );

    let foreign = SemanticStoreOwner::new();
    assert!(matches!(
        foreign.publish_composed_members(
            &shape,
            completed,
            || -> Result<(), ()> { panic!("a foreign owner cannot reach adjacent publication") },
            |_, _| {}
        ),
        Err(MemberCompositionPublicationError::<()>::Input(
            SemanticInputError::DifferentOwner
        ))
    ));
}

#[test]
fn lowered_layout_transfers_its_composition_without_replacing_an_independent_selection() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let (unrelated, _) = source_shape_named(&owner, "Unrelated", 64994);
    let mut fields = source.definition().as_ref().clone();
    crate::append_test_field(
        &mut fields,
        (
            "contributed".into(),
            crate::default_field(scalar),
            Vec::new(),
        ),
    );
    let mut builder = owner.compose_member_shape(&source).unwrap();
    builder.set_template_fields(template_fields(&fields));
    let issuer_only = owner.intern_type(crate::Type::FixedArray {
        element: scalar,
        length: 37,
    });
    let inputs = owner
        .records()
        .selected_values([scalar, issuer_only], [])
        .unwrap();
    let type_namespace = |namespace: &SelectedMemberNamespace| {
        let fields = namespace.definition().template_fields().unwrap();
        let members: Vec<_> = fields
            .members()
            .iter()
            .map(|member| {
                owner
                    .select_member_type(namespace, member.identity, Some(scalar), [&inputs])
                    .unwrap()
            })
            .collect();
        owner
            .complete_member_namespace(namespace, &members, [&inputs])
            .unwrap()
    };
    let namespace = builder.finish_namespace().unwrap();
    let shape = type_namespace(&namespace);
    let mut other_builder = owner.compose_member_shape(&source).unwrap();
    other_builder.set_template_fields(template_fields(&fields));
    let other_namespace = other_builder.finish_namespace().unwrap();
    let other_shape = type_namespace(&other_namespace);
    assert!(shape.uses_namespace(&namespace));
    assert!(!shape.uses_namespace(&other_namespace));
    assert_eq!(shape.definition(), other_shape.definition());
    assert!(!Arc::ptr_eq(shape.definition(), other_shape.definition()));
    let mut completed = shape.definition().as_ref().clone();
    completed.source_complete = true;
    let issued = std::cell::OnceCell::new();
    let source_image = Arc::new(owner.snapshot());
    owner
        .publish_composed_members(
            &shape,
            Arc::new(completed),
            || Ok::<_, ()>(()),
            |proof, _| issued.set(proof).unwrap(),
        )
        .unwrap();
    let proof = issued.get().unwrap();
    let id = proof.definition().id;
    let lexical = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    let lexical_record = lexical.records().aggregate_record(id).unwrap();
    let selected = lexical.input_receipt();
    let lexical = lexical.freeze_selected(&selected).unwrap();
    let reflected = lexical
        .fork_for_composed_reflection(&owner, &selected, proof)
        .unwrap()
        .records()
        .aggregate_record(id)
        .unwrap();
    assert!(proof.authenticates_reflection_successor(&lexical_record, &reflected));
    assert!(Arc::ptr_eq(
        &lexical.image_records().aggregate_record(id).unwrap(),
        &lexical_record
    ));
    // An ambient checking Shape is not the physical record selected by this
    // request. Reflecting the issued successor must not replay its Shape into
    // that slot, but an independently selected Shape must still be refused.
    let mut selected = selected;
    selected.aggregates = vec![(id, Arc::clone(&lexical_record))];
    let mut ambient = lexical
        .fork_for_construction(&owner)
        .unwrap()
        .freeze_selected(&selected)
        .unwrap();
    Arc::make_mut(&mut ambient.member_facets).insert_selected_shape(other_shape.clone());
    let reflected = ambient
        .fork_for_composed_reflection(&owner, &selected, proof)
        .unwrap()
        .records()
        .aggregate_record(id)
        .unwrap();
    assert!(Arc::ptr_eq(&reflected, proof.definition()));
    let mut independent = selected;
    use super::source_members::{SourceRead, SourceReadKey};
    independent.source_members.insert(
        SourceReadKey::SelectedShape(id),
        SourceRead::SelectedShape(other_shape.clone()),
    );
    assert!(matches!(
        ambient.fork_for_composed_reflection(&owner, &independent, proof),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    let revision = owner.snapshot().revision();
    owner
        .publish_composed_members(
            &shape,
            Arc::clone(proof.definition()),
            || Ok::<_, ()>(()),
            |repeat, _| assert!(repeat.completes(&shape)),
        )
        .unwrap();
    assert_eq!(owner.snapshot().revision(), revision);
    assert!(matches!(owner.publish_composed_members(
        &other_shape, Arc::clone(proof.definition()),
        || -> Result<(), ()> { panic!("incompatible reuse reached adjacent publication") },
        |_, _| unreachable!(),
    ), Err(MemberCompositionPublicationError::Input(SemanticInputError::ChangedAggregate(changed))) if changed == id));
    let lowering = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    assert!(
        lowering
            .fork_for_image()
            .unwrap()
            .seal()
            .unwrap()
            .member_facets
            .completed_composition(id)
            .is_none()
    );
    let captured = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let retained = captured
        .member_facets
        .completed_composition(id)
        .expect("snapshot retains installed composition");
    assert!(retained.completes(&shape));
    assert!(!retained.completes(&other_shape));
    assert!(Arc::ptr_eq(retained.definition(), proof.definition()));
    // Lexical checking and physical layout are distinct selections. Recreate
    // their coexistence in an initializer result without selecting Content.
    let equal_lexical = source
        .clone()
        .with_test_record(Arc::new(source.definition().as_ref().clone()));
    for (lexical, accepts) in [(&source, true), (&equal_lexical, false)] {
        let mut image = captured.clone();
        Arc::make_mut(&mut image.member_facets).insert_selected_shape(lexical.clone());
        let construction = image.fork_for_construction(&owner).unwrap();
        let reader = construction.record_scope().unwrap();
        assert!(Arc::ptr_eq(
            &reader.aggregate_record(id).unwrap(),
            proof.definition()
        ));
        let mut input = reader.input_receipt();
        let key = SourceReadKey::SelectedShape(id);
        input
            .source_members
            .insert(key, SourceRead::SelectedShape(lexical.clone()));
        image.authenticates(&input).unwrap();
        assert!(!input.contains_source_content(id));
        assert!(matches!(
            construction.prepare_initializer_transfer(&reader, [(&input, false)]),
            Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
        ));
        let result = construction.prepare_initializer_transfer(&reader, [(&input, true)]);
        if accepts {
            let admitted = result.unwrap();
            assert!(!admitted.receipt().source_members.contains_key(&key));
            let sealed = admitted.freeze_selected(admitted.receipt()).unwrap();
            assert!(Arc::ptr_eq(
                &sealed.image_records().aggregate_record(id).unwrap(),
                proof.definition()
            ));
        } else {
            assert!(
                matches!(result, Err(SemanticInputError::ChangedAggregate(changed)) if changed == id)
            );
        }
    }
    // A checking scope can pin lexical Content while its source image already
    // owns the exact completed layout. Reflection must not replay its Shape.
    let mut shadowed = captured
        .fork_for_construction(&owner)
        .unwrap()
        .input_receipt();
    shadowed.aggregates = vec![(id, Arc::clone(&lexical_record))];
    let shadowed_image = captured
        .fork_for_construction(&owner)
        .unwrap()
        .freeze_selected(&shadowed)
        .unwrap();
    let reflected = shadowed_image
        .fork_for_composed_reflection(&owner, &shadowed, proof)
        .unwrap()
        .records()
        .aggregate_record(id)
        .unwrap();
    assert!(Arc::ptr_eq(&reflected, proof.definition()));
    assert!(Arc::ptr_eq(
        &shadowed_image.image_records().aggregate_record(id).unwrap(),
        &lexical_record
    ));
    // Initializer publication resumes its own physical record scope, even
    // if the construction retains a different pin for another reader.
    let publishing = shadowed_image.fork_for_construction(&owner).unwrap();
    let reader = publishing.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &reader.aggregate_record(id).unwrap(),
        proof.definition(),
    ));
    let producer = reader.input_receipt();
    assert!(producer.pins_aggregate(proof.definition()));
    assert!(matches!(
        publishing.prepare_selected_values(&producer),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let transfer = publishing
        .prepare_initializer_transfer(&reader, [(&producer, true)])
        .unwrap();
    let result = transfer.freeze_selected(transfer.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(id).unwrap(),
        proof.definition(),
    ));
    drop(transfer);
    assert!(matches!(
        publishing.prepare_initializer_transfer(&reader, [(&producer, true), (&shadowed, false)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let snapshot = owner.snapshot();
    let narrow = AggregateStore::from_selected_records(
        BTreeMap::from([(id, Arc::clone(proof.definition()))]),
        snapshot.aggregates(),
    );
    assert_eq!(narrow.installed_compositions().count(), 1);
    assert_eq!(
        AggregateStore::from_selected_records(BTreeMap::new(), snapshot.aggregates())
            .installed_compositions()
            .count(),
        0
    );
    let mut restored = snapshot.aggregates().clone();
    restored.restore(id, Arc::new(proof.definition().as_ref().clone()));
    assert_eq!(restored.installed_compositions().count(), 0);
    assert_eq!(snapshot.aggregates().installed_compositions().count(), 1);
    // A checking scope and construction reader share facets but not pins.
    // Capture both readers before publication is admitted to this image.
    let scoped = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    let body = scoped.record_scope().unwrap();
    let construction = scoped.records();
    let independent = scoped.record_scope().unwrap();
    let prior = independent.aggregate_record(id).unwrap();
    assert!(!Arc::ptr_eq(&prior, proof.definition()));
    assert!(matches!(
        scoped.prepare_scoped_member_composition(&independent, &independent.input_receipt(), proof),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    scoped
        .prepare_scoped_member_composition(&body, &body.input_receipt(), proof)
        .unwrap()
        .commit();
    for reader in [&body, &construction] {
        assert!(Arc::ptr_eq(
            &reader.finalized_aggregate_record(id).unwrap(),
            proof.definition()
        ));
    }
    // Placement custody is narrower than the operation that admitted it.
    let placement = scoped.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &placement.aggregate_record(id).unwrap(),
        proof.definition(),
    ));
    let emitted = placement.input_receipt();
    assert!(emitted.pins_aggregate(proof.definition()));
    assert!(!emitted.pins_aggregate(&Arc::new(proof.definition().as_ref().clone())));
    scoped
        .freeze_selected(&emitted)
        .unwrap()
        .authenticates(&emitted)
        .unwrap();

    let minimal_frame = scoped.freeze_selected(&emitted).unwrap();
    assert!(!emitted.type_ids().any(|ty| ty == issuer_only));
    let lexical_scope = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    let mut lexical = lexical_scope.admit_selected_member_shape(&shape).unwrap();
    lexical.types.retain(|(ty, _)| *ty != issuer_only);
    let lexical_image = lexical_scope.freeze_selected(&lexical).unwrap();
    let joined = lexical_image
        .join_emitted_frame_inputs(&owner, &lexical, &minimal_frame, &emitted, id)
        .unwrap();
    let (image, joined_receipt) = joined.selection();
    assert!(joined_receipt.type_ids().any(|ty| ty == issuer_only));
    assert!(image.image_records().type_record(issuer_only).is_some());
    joined.authenticates().unwrap();

    let unrelated_id = unrelated.definition().id;
    placement.aggregate_record(unrelated_id).unwrap();
    let with_unrelated = placement.input_receipt();
    let receiver = scoped.freeze_selected(&with_unrelated).unwrap();
    let joined = receiver
        .join_emitted_frame_inputs(&owner, &emitted, &minimal_frame, &emitted, id)
        .unwrap();
    let (image, joined_receipt) = joined.selection();
    let unrelated_key = source_members::SourceReadKey::ImageAggregate(unrelated_id);
    let unrelated_pin = with_unrelated.source_members.get(&unrelated_key).unwrap();
    assert!(!emitted.source_members.contains_key(&unrelated_key));
    assert!(
        joined_receipt
            .source_members
            .get(&unrelated_key)
            .is_some_and(|read| read.same_facet(unrelated_pin))
    );
    assert!(
        image
            .aggregate_pins
            .source
            .get(&unrelated_key)
            .is_some_and(|read| read.same_facet(unrelated_pin))
    );

    let layout_shape = lowering.admit_selected_member_shape(&shape).unwrap();
    lowering.admit_completed_composition(proof).unwrap();
    let records = lowering.records();
    assert!(Arc::ptr_eq(
        &records.aggregate_record(id).unwrap(),
        proof.definition()
    ));
    let unrelated_record = records.aggregate_record(unrelated.definition().id).unwrap();
    let mut layout = records.input_receipt();
    layout.merge_selected(&layout_shape).unwrap();
    assert!(
        layout
            .source_members
            .get(&source_members::SourceReadKey::SelectedNamespace(id))
            .is_some()
    );
    let unrelated_key = source_members::SourceReadKey::ImageAggregate(unrelated_record.id);
    assert!(layout.pins_aggregate(proof.definition()));
    assert!(!layout.contains_source_content(id));
    let admitted = lowering
        .prepare_initializer_transfer(&records, [(&layout, true)])
        .expect("an initializer can return its exact completed Shape and issuing Namespace");
    let sealed = admitted.freeze_selected(admitted.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &sealed.image_records().aggregate_record(id).unwrap(),
        proof.definition(),
    ));
    assert!(
        admitted
            .receipt()
            .source_members
            .contains_key(&unrelated_key)
    );
    drop(admitted);
    assert!(matches!(
        lowering.prepare_initializer_transfer(&records, [(&layout, false)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let namespace_key = SourceReadKey::SelectedNamespace(id);
    assert!(layout.observes_selected_member_namespace(&namespace));
    let names = namespace.read_receipt();
    assert!(!names.pins_aggregate(proof.definition()));
    let physical = lowering.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &physical.aggregate_record(id).unwrap(),
        proof.definition(),
    ));
    let transferred = lowering
        .prepare_initializer_transfer(&physical, [(&names, true)])
        .expect("an original namespace receipt can carry its receiver's exact composed layout");
    let selected = transferred.receipt();
    assert!(selected.pins_aggregate(proof.definition()));
    assert!(!selected.source_members.contains_key(&namespace_key));
    let sealed = transferred.freeze_selected(selected).unwrap();
    assert!(Arc::ptr_eq(
        &sealed.image_records().aggregate_record(id).unwrap(),
        proof.definition(),
    ));
    drop(transferred);
    assert!(matches!(
        lowering.prepare_initializer_transfer(&physical, [(&names, true), (&names, false)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    assert!(matches!(
        lowering.prepare_initializer_transfer(&physical, [(&other_namespace.read_receipt(), true)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let mut alien = layout.clone();
    alien.source_members.insert(
        SourceReadKey::SelectedShape(id),
        SourceRead::SelectedShape(other_shape.clone()),
    );
    assert!(matches!(
        lowering.prepare_initializer_transfer(&records, [(&alien, true)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let unrelated_read = layout
        .source_members
        .get(&unrelated_key)
        .expect("producer pins the unrelated record through its image");
    let producer = lowering.freeze_selected(&layout).unwrap();

    let checker = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    checker.admit_selected_member_shape(&shape).unwrap();
    let original = checker.records().input_receipt();
    let receiver = checker.freeze_selected(&original).unwrap();
    assert!(
        matches!(receiver.extend_selected(&owner, &original, [], [&layout]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id)
    );
    let fresh = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    let fresh_receipt = fresh.records().input_receipt();
    let fresh = fresh.freeze_selected(&fresh_receipt).unwrap();
    for (receiver, original) in [(&receiver, &original), (&fresh, &fresh_receipt)] {
        let (image, receipt) = receiver
            .extend_selected_layout(&owner, original, &producer, &layout, id)
            .unwrap();
        image.authenticates(&receipt).unwrap();
        assert!(Arc::ptr_eq(
            &image.image_records().aggregate_record(id).unwrap(),
            proof.definition()
        ));
        assert!(
            image
                .member_facets
                .selected_shape(id)
                .is_some_and(|shape| proof.completes(shape))
        );
        assert!(receiver.member_facets.completed_composition(id).is_none());
        assert!(
            receipt
                .source_members
                .get(&unrelated_key)
                .is_some_and(|read| read.same_facet(unrelated_read))
        );
        assert!(Arc::ptr_eq(
            &image
                .image_records()
                .aggregate_record(unrelated_record.id)
                .unwrap(),
            &unrelated_record,
        ));
    }

    let mut omitted = layout.clone();
    omitted.source_members.remove(&unrelated_key);
    let (image, receipt) = fresh
        .extend_selected_layout(&owner, &fresh_receipt, &producer, &omitted, id)
        .unwrap();
    assert!(receipt.source_members.get(&unrelated_key).is_none());
    assert!(Arc::ptr_eq(
        &image
            .image_records()
            .aggregate_record(unrelated_record.id)
            .unwrap(),
        &unrelated_record,
    ));

    let other = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    let other_receipt = other.admit_selected_member_shape(&other_shape).unwrap();
    let other_image = other.freeze_selected(&other_receipt).unwrap();
    assert!(matches!(
        other_image.extend_selected_layout(&owner, &other_receipt, &producer, &layout, id),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));

    // A separate check made a whole-record read of the lexical predecessor
    // instead of selecting only the shape to be completed.
    let independent = owner
        .construction_for_image(Arc::clone(&source_image))
        .unwrap();
    let pinned = independent.records().aggregate_record(id).unwrap();
    assert!(!Arc::ptr_eq(&pinned, proof.definition()));
    let independent_receipt = independent.records().input_receipt();
    let independent = independent.freeze_selected(&independent_receipt).unwrap();
    assert!(matches!(
        independent.extend_selected_layout(&owner, &independent_receipt, &producer, &layout, id),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    let other_pin = owner
        .construction_for_image(Arc::new(source_image.as_ref().clone()))
        .unwrap();
    other_pin.records().aggregate_record(id).unwrap();
    let other_receipt = other_pin.records().input_receipt();
    let other_pin = other_pin.freeze_selected(&other_receipt).unwrap();
    assert!(
        matches!(other_pin.join_emitted_frame_inputs(&owner, &other_receipt, &producer, &layout, id),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id)
    );
    assert!(Arc::ptr_eq(
        &independent.image_records().aggregate_record(id).unwrap(),
        &pinned
    ));

    let foreign = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let foreign_receipt = foreign.records().input_receipt();
    let foreign = foreign.freeze_selected(&foreign_receipt).unwrap();
    assert!(matches!(
        foreign.extend_selected_layout(&owner, &foreign_receipt, &producer, &layout, id),
        Err(SemanticInputError::DifferentImage)
    ));
    // A selected Shape may accompany the entry's lexical receipt, not just
    // a later body. Authenticate it before projecting it in either image route.
    for backing in [
        Arc::clone(&source_image),
        Arc::new(source_image.as_ref().clone()),
    ] {
        for (selected, accepted) in [(&shape, true), (&other_shape, false)] {
            let lexical_scope = owner.construction_for_image(Arc::clone(&backing)).unwrap();
            let lexical = lexical_scope.admit_selected_member_shape(selected).unwrap();
            let lexical_image = lexical_scope.freeze_selected(&lexical).unwrap();
            let joined =
                lexical_image.join_emitted_frame_inputs(&owner, &lexical, &producer, &layout, id);
            if accepted {
                let joined = joined.unwrap();
                joined.authenticates().unwrap();
                assert!(joined.covers_emitted_record(proof.definition()));
                lexical_image.authenticates(&lexical).unwrap();
            } else {
                assert!(
                    matches!(joined, Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id)
                );
                let mut omitted = lexical.clone();
                omitted
                    .source_members
                    .remove(&SourceReadKey::SelectedShape(id));
                lexical_image.authenticates(&omitted).unwrap();
                assert!(matches!(
                    lexical_image.join_emitted_frame_inputs(&owner, &omitted, &producer, &layout, id),
                    Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
                ));
            }
        }
    }

    let cross_image = owner
        .construction_for_image(Arc::new(source_image.as_ref().clone()))
        .unwrap();
    let other_cross = owner
        .construction_for_image(Arc::new(source_image.as_ref().clone()))
        .unwrap();
    let other_receipt = other_cross
        .admit_selected_member_shape(&other_shape)
        .unwrap();
    let other_cross = other_cross.freeze_selected(&other_receipt).unwrap();
    assert!(
        matches!(other_cross.join_emitted_frame_inputs(&owner, &other_receipt, &producer, &layout, id), Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id)
    );
    let body = cross_image.admit_selected_member_shape(&shape).unwrap();
    // The joining entry and checked body have separate receipt scopes.
    let lexical = cross_image.records().input_receipt();
    let cross_image = cross_image.freeze_selected(&lexical).unwrap();
    let joined = cross_image
        .join_emitted_frame_inputs(&owner, &lexical, &producer, &layout, id)
        .unwrap();
    joined.authenticates().unwrap();
    cross_image.authenticates(&body).unwrap();
    // A complete emitted record needs no read from the separate lexical
    // source image. An allocation with equal data is not the emitted record.
    assert!(joined.covers_emitted_record(proof.definition()));
    assert!(!joined.covers_emitted_record(&proof.definition().as_ref().clone()));
    assert!(joined.needs_body_authentication(&body));
    assert!(!joined.needs_body_authentication(&lexical));
    let (entry, receipt) = joined
        .extend_executable_inputs(&owner, [(Some(&cross_image), &body), (None, &lexical)])
        .expect("the frame proves the exact checked body Shape");
    entry.authenticates(&receipt).unwrap();
    assert!(Arc::ptr_eq(
        &entry.image_records().aggregate_record(id).unwrap(),
        proof.definition()
    ));
    assert!(matches!(
        entry.extend_selected(&owner, &receipt, [], [&body]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    // An image-backed dependency read is not an explicit whole-record pin.
    assert!(!independent_receipt.aggregate_ids().any(|pin| pin == id));
    // A true independent whole pin still refuses, even beside a projectable Shape.
    assert_eq!(shadowed.compare_aggregate_pin(&layout, id), Some(false));
    for image in [Some(&shadowed_image), None] {
        assert!(matches!(
            joined.extend_executable_inputs(
                &owner,
                [(Some(&cross_image), &body), (image, &shadowed)],
            ),
            Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
        ));
    }
    // Same source revision, but this body image selected a different Shape.
    assert!(matches!(
        joined.extend_bodies(&owner, [(&other_cross, &body)]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    assert!(matches!(
        joined.extend_bodies(&owner, [(&other_cross, &other_receipt)]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    assert!(matches!(
        cross_image.join_emitted_frame_inputs(&owner, &foreign_receipt, &producer, &layout, id),
        Err(SemanticInputError::DifferentImage)
    ));
    assert!(matches!(
        cross_image.join_emitted_frame_inputs(&owner, &lexical, &producer, &foreign_receipt, id),
        Err(SemanticInputError::DifferentImage)
    ));
}

#[test]
fn discovers_only_installed_compositions_that_complete_the_checked_shape() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let mut fields = source.definition().as_ref().clone();
    crate::append_test_field(
        &mut fields,
        (
            "contributed".into(),
            crate::default_field(scalar),
            Vec::new(),
        ),
    );
    let compose = || {
        let mut builder = owner.compose_member_shape(&source).unwrap();
        builder.set_template_fields(template_fields(&fields));
        builder.finish([]).unwrap()
    };
    let checked = compose();
    let independent = compose();
    assert_eq!(checked.definition(), independent.definition());
    let snapshot = Arc::new(owner.snapshot());
    let receiver = owner.construction_for_image(Arc::clone(&snapshot)).unwrap();
    let records = receiver.record_scope().unwrap();
    let checked_receipt = checked.read_receipt();
    assert!(
        receiver
            .installed_member_compositions_for_receipt(&records, &checked_receipt)
            .unwrap()
            .is_empty()
    );

    let mut completed = checked.definition().as_ref().clone();
    completed.source_complete = true;
    let completed = Arc::new(completed);
    owner
        .publish_composed_members(
            &checked,
            Arc::clone(&completed),
            || Ok::<_, ()>(()),
            |_, _| {},
        )
        .unwrap();
    let revision = owner.snapshot().revision();
    let retained = records.input_receipt();
    let proofs = receiver
        .installed_member_compositions_for_receipt(&records, &checked_receipt)
        .unwrap();
    let [proof] = proofs.as_slice() else {
        panic!("expected one installed completion")
    };
    assert!(proof.completes(&checked));
    assert!(Arc::ptr_eq(proof.definition(), &completed));
    assert!(
        receiver
            .installed_member_compositions_for_receipt(&records, &independent.read_receipt())
            .unwrap()
            .is_empty()
    );

    let foreign = SemanticStoreOwner::new();
    let (foreign_shape, _) = source_shape(&foreign);
    assert_eq!(foreign_shape.definition().id, checked.definition().id);
    assert!(matches!(
        receiver.installed_member_compositions_for_receipt(&records, &foreign_shape.read_receipt()),
        Err(SemanticInputError::DifferentOwner)
    ));
    let unrelated = owner.construction_for_image(snapshot).unwrap();
    assert!(matches!(
        receiver.installed_member_compositions_for_receipt(
            &unrelated.record_scope().unwrap(),
            &checked_receipt
        ),
        Err(SemanticInputError::DifferentImage)
    ));
    assert_eq!(owner.snapshot().revision(), revision);
    assert!(records.input_receipt().same_inputs(&retained));

    receiver
        .prepare_scoped_member_composition(&records, &retained, proof)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &records
            .finalized_aggregate_record(checked.definition().id)
            .unwrap(),
        &completed
    ));
}

#[test]
fn scoped_composition_uses_the_resumed_readers_own_pins() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let mut fields = source.definition().as_ref().clone();
    crate::append_test_field(
        &mut fields,
        (
            "contributed".into(),
            crate::default_field(scalar),
            Vec::new(),
        ),
    );
    let mut builder = owner.compose_member_shape(&source).unwrap();
    builder.set_template_fields(template_fields(&fields));
    let shape = builder.finish([]).unwrap();
    let id = shape.definition().id;
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let root = construction.records();
    let pinned = root.aggregate_record(id).unwrap();
    let root_receipt = root.input_receipt();
    let reader = construction.record_scope().unwrap();
    let pinned_reader = construction.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &pinned_reader.aggregate_record(id).unwrap(),
        &pinned
    ));
    let resume = |reads: &SemanticRecords<'_>| {
        let receipt = reads.input_receipt();
        let image = construction.freeze_selected(&receipt).unwrap();
        let reader = construction
            .resume_selected_record_scope(&image, &receipt)
            .unwrap();
        (reader, receipt)
    };
    let (reader, retained) = resume(&reader);
    let (pinned_reader, pinned_inputs) = resume(&pinned_reader);

    let mut definition = shape.definition().as_ref().clone();
    definition.source_complete = true;
    let published = std::cell::OnceCell::new();
    owner
        .publish_composed_members(
            &shape,
            Arc::new(definition),
            || Ok::<_, ()>(()),
            |proof, _| published.set(proof).unwrap(),
        )
        .unwrap();
    let completed = published.get().unwrap();
    assert!(matches!(
        construction.admit_selected_member_shape(&shape),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    assert!(matches!(
        construction.prepare_scoped_member_composition(&pinned_reader, &pinned_inputs, completed),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    assert!(pinned_reader.input_receipt().same_inputs(&pinned_inputs));
    assert!(matches!(
        construction.prepare_scoped_member_composition(&reader, &pinned_inputs, completed),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    drop(
        construction
            .prepare_scoped_member_composition(&reader, &retained, completed)
            .unwrap(),
    );
    let unchanged = construction.freeze_selected(&retained).unwrap();
    assert!(unchanged.member_facets.selected_shape(id).is_none());
    assert!(unchanged.member_facets.completed_composition(id).is_none());
    let receipt = construction
        .prepare_scoped_member_composition(&reader, &retained, completed)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &reader.aggregate_record(id).unwrap(),
        completed.definition()
    ));
    assert!(root.input_receipt().same_inputs(&root_receipt));
    let mut selected = reader.input_receipt();
    selected.merge_selected(&receipt).unwrap();
    let frame = construction.freeze_selected(&selected).unwrap();
    frame.authenticates(&selected).unwrap();
    let reflection = frame.fork_for_construction(&owner).unwrap();
    assert!(Arc::ptr_eq(
        &reflection.records().aggregate_record(id).unwrap(),
        completed.definition()
    ));
    // Replaying that exact completed read must not ask for a different whole Shape record.
    construction
        .prepare_scoped_member_composition(&reader, &selected, completed)
        .unwrap()
        .commit();
}

#[test]
fn scoped_composition_replays_its_exact_lexical_shape() {
    let owner = SemanticStoreOwner::new();
    let (mut lexical, scalar) = source_shape(&owner);
    let id = lexical.definition().id;
    let dependency = owner.intern_constant(ConstantValue::Integer(37.into()));
    lexical.inputs = Arc::from([owner
        .records()
        .selected_values([scalar], [dependency])
        .unwrap()]);
    let compose = || {
        let mut builder = owner.compose_member_shape(&lexical).unwrap();
        builder.set_template_fields(template_fields(lexical.definition()));
        builder.finish([]).unwrap()
    };
    let incoming = compose();
    let unrelated = compose();
    assert_eq!(unrelated.definition(), incoming.definition());

    let snapshot = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&snapshot)).unwrap();
    let receiver = construction.record_scope().unwrap();
    let pin = construction.record_scope().unwrap();
    let preceding_record = pin.aggregate_record(id).unwrap();
    let mut retained = construction.admit_selected_member_shape(&lexical).unwrap();
    let before = construction.freeze_selected(&retained).unwrap();
    before.authenticates(&retained).unwrap();
    let other = owner.construction_for_image(snapshot).unwrap();
    let unrelated_receipt = other.admit_selected_member_shape(&unrelated).unwrap();
    let mut definition = incoming.definition().as_ref().clone();
    definition.source_complete = true;
    let published = std::cell::OnceCell::new();
    owner
        .publish_composed_members(
            &incoming,
            Arc::new(definition),
            || Ok::<_, ()>(()),
            |proof, _| published.set(proof).unwrap(),
        )
        .unwrap();
    let proof = published.get().unwrap();
    assert!(proof.retains_lexical_shape(&lexical));
    assert!(!Arc::ptr_eq(&preceding_record, proof.definition()));

    assert!(matches!(
        construction.prepare_scoped_member_composition(&receiver, &unrelated_receipt, proof),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    assert!(matches!(
        construction.prepare_scoped_member_composition(&pin, &retained, proof),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    let admission = construction
        .prepare_scoped_member_composition(&receiver, &retained, proof)
        .unwrap();
    admission.merge_scoped_receipt(&mut retained).unwrap();
    admission.commit();
    let checked = incoming.read_receipt();
    let emitted = owner.records().selected_values([], [dependency]).unwrap();
    let replay = construction
        .prepare_selected_receipts([&checked, &emitted])
        .unwrap()
        .commit();
    retained.merge_selected(&replay).unwrap();
    assert!(retained.observes_selected_member_shape(&incoming));
    assert!(!retained.observes_selected_member_shape(&lexical));
    assert!(retained.constant_ids().any(|id| id == dependency));
    let frozen = construction.freeze_selected(&retained).unwrap();
    frozen.authenticates(&retained).unwrap();
    assert!(
        frozen
            .member_facets
            .completed_composition(id)
            .is_some_and(|completion| completion.retains_lexical_shape(&lexical))
    );
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(id).unwrap(),
        proof.definition()
    ));
    assert!(Arc::ptr_eq(
        &before.image_records().aggregate_record(id).unwrap(),
        lexical.definition()
    ));
}

#[test]
fn fresh_body_composition_does_not_replace_archived_readers() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let publish = |names: &[&str]| {
        let mut fields = source.definition().as_ref().clone();
        for &name in names {
            crate::append_test_field(
                &mut fields,
                (name.into(), crate::default_field(scalar), Vec::new()),
            );
        }
        let mut builder = owner.compose_member_shape(&source).unwrap();
        builder.set_template_fields(template_fields(&fields));
        let shape = builder.finish([]).unwrap();
        let mut definition = shape.definition().as_ref().clone();
        definition.source_complete = true;
        let published = std::cell::OnceCell::new();
        owner
            .publish_composed_members(
                &shape,
                Arc::new(definition),
                || Ok::<_, ()>(()),
                |proof, _| published.set(proof).unwrap(),
            )
            .unwrap();
        published.into_inner().unwrap()
    };
    let before = publish(&["first"]);
    let id = before.definition().id;
    let archive = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let archived_reader = archive.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &archived_reader.aggregate_record(id).unwrap(),
        before.definition()
    ));
    let archived_reads = archived_reader.input_receipt();
    let after = publish(&["first", "second"]);
    let independent = archive.record_scope().unwrap();
    assert!(matches!(
        archive.prepare_scoped_member_composition(&independent, &independent.input_receipt(), &after),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));

    let body = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let reader = body.record_scope().unwrap();
    body.prepare_scoped_member_composition(&reader, &reader.input_receipt(), &after)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &reader.aggregate_record(id).unwrap(),
        after.definition()
    ));
    let body_reads = reader.input_receipt();
    let body_image = body.freeze_selected(&body_reads).unwrap();
    assert!(matches!(
        archive.resume_selected_record_scope(&body_image, &body_reads),
        Err(SemanticInputError::DifferentImage)
    ));
    let (_body, resumed_reader) = body_image.resume_construction(&owner, &body_reads).unwrap();
    assert!(Arc::ptr_eq(
        &resumed_reader.aggregate_record(id).unwrap(),
        after.definition()
    ));
    assert!(archived_reader.input_receipt().same_inputs(&archived_reads));
    assert!(Arc::ptr_eq(
        &independent.aggregate_record(id).unwrap(),
        before.definition()
    ));

    let target = crate::TargetSpec::linux_x86_64();
    let ty = source.aggregate_type();
    let scope = std::collections::BTreeSet::from([id]);
    let mut before_reflection = archive
        .fork_for_reflection(&archived_reader, &scope)
        .unwrap();
    let mut after_reflection = body.fork_for_reflection(&reader, &scope).unwrap();
    let mut cache = crate::TypeInfoStore::new();
    let first = cache
        .type_info(&mut before_reflection, ty, &target)
        .unwrap();
    let old_size = cache.get(first).unwrap().size;
    let mut fresh = crate::TypeInfoStore::new();
    let second = fresh.type_info(&mut after_reflection, ty, &target).unwrap();
    assert_eq!(fresh.get(second).unwrap().size, old_size + 8);
    assert!(matches!(
        cache.type_info(&mut after_reflection, ty, &target),
        Err(crate::TypeInfoError::UnsupportedType(message))
            if message.contains("no longer matches its semantic source")
    ));
    assert_eq!(cache.get(first).unwrap().size, old_size);
    assert!(archived_reader.input_receipt().same_inputs(&archived_reads));
}

#[test]
fn whole_aggregate_transfer_carries_its_senders_value_edges() {
    let owner = SemanticStoreOwner::new();
    let older = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let default = owner.intern_constant(crate::ConstantValue::Integer(173.into()));
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (pointee, _) = source_shape_named(&owner, "Pointee", 77282);
    let pointer = owner.intern_type(Type::Pointer {
        pointee: pointee.aggregate_type(),
        typed: true,
    });
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Transfer_Value_Edges".into(),
            source_fingerprint: 77281,
        })
        .unwrap();
    draft.set_source(AggregateSourceId::new(77281, TextRange::new(0, 40)));
    let mut field = crate::default_field(scalar);
    field.initialization = crate::FieldInitializationSpec::DeclaredDefault(default);
    crate::append_test_field(draft.definition_mut(), ("value".into(), field, Vec::new()));
    crate::append_test_field(
        draft.definition_mut(),
        ("next".into(), crate::default_field(pointer), Vec::new()),
    );
    draft.definition_mut().source_complete = true;
    let id = draft.id();
    draft.publish(owner.records().input_receipt()).unwrap();

    let storage = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let sender = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let reader = sender.record_scope().unwrap();
    let definition = reader.aggregate_record(id).unwrap();
    let selected = reader.input_receipt();
    assert!(!selected.constant_ids().any(|id| id == default));
    assert!(older.records().constant_record(default).is_none());
    let image = sender.freeze_selected(&selected).unwrap();
    let transfer = image.transferable_inputs(&selected).unwrap();
    assert!(transfer.constant_ids().any(|id| id == default));
    assert!(
        transfer
            .selected_whole_aggregate_records(&image.image_records())
            .unwrap()
            .any(|record| Arc::ptr_eq(&record, &definition))
    );
    let values = image.transfer_value_inputs(&selected).unwrap();
    assert!(values.aggregate_ids().next().is_none());
    older.admit_selected_values(&values).unwrap();
    assert_eq!(
        older.records().constant_record(default),
        image.image_records().constant_record(default)
    );
    assert!(older.records().aggregate_record(id).is_none());

    let placed = image
        .placed_storage_inputs(&owner, storage, &older.records().input_receipt())
        .unwrap();
    let admitted = older.admit_selected_values(&placed).unwrap();
    let received = older.freeze_selected(&admitted).unwrap();
    let records = received.image_records();
    let id = pointee.definition().id;
    assert!(records.aggregate_identity(id).is_some());
    assert!(records.aggregate_record(id).is_none());
}

#[test]
fn candidate_keeps_the_actual_nested_member_receipt_and_refuses_a_conflicting_view() {
    let owner = SemanticStoreOwner::new();
    let (source, _) = source_shape(&owner);
    let (nested, scalar) = source_shape_named(&owner, "Nested", 64998);
    let image = Arc::new(owner.snapshot());
    let checking = owner.construction_for_image(Arc::clone(&image)).unwrap();
    checking.admit_selected_member_shape(&nested).unwrap();
    let records = checking.records();
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([1; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let member = crate::MemberPath::select(&records, nested.aggregate_type(), "seed", origin, None)
        .unwrap()
        .expect("actual nested member selection");
    let selected_type = member.target_type(&records, None).unwrap();
    assert_eq!(selected_type, scalar);
    let selected = records.input_receipt();
    assert!(selected.observes_selected_member_shape(&nested));
    let mut fields = source.definition().as_ref().clone();
    crate::append_test_field(
        &mut fields,
        (
            "dependent".into(),
            crate::default_field(selected_type),
            Vec::new(),
        ),
    );
    let mut builder = owner.compose_member_shape(&source).unwrap();
    builder.set_template_fields(template_fields(&fields));
    let candidate = builder.finish([&selected]).unwrap();
    assert!(
        candidate
            .selected_inputs()
            .iter()
            .any(|input| input.same_inputs(&selected))
    );
    let capturing = owner.construction_for_image(Arc::clone(&image)).unwrap();
    capturing.admit_selected_member_shape(&candidate).unwrap();
    capturing
        .records()
        .aggregate_record(candidate.definition().id)
        .unwrap();
    let receipt = capturing.records().input_receipt();
    let frozen = capturing.freeze_selected(&receipt).unwrap();
    frozen.image_records().authenticates(&selected).unwrap();
    let next = owner.construction_for_image(Arc::clone(&image)).unwrap();
    next.admit_selected_receipts([&receipt]).unwrap();
    assert_eq!(
        next.records()
            .aggregate_record(nested.definition().id)
            .unwrap()
            .template_fields()
            .unwrap()
            .members()[0]
            .payload
            .ty,
        crate::FieldTypeSpec::Known(scalar)
    );

    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let mut changed_fields = nested.definition().as_ref().clone();
    changed_fields.update_test_field("seed", |field| field.ty = crate::FieldTypeSpec::Known(byte));
    let mut changed = owner.compose_member_shape(&nested).unwrap();
    changed.set_template_fields(template_fields(&changed_fields));
    let changed = changed
        .finish([&owner.records().selected_values([byte], []).unwrap()])
        .unwrap();
    let receiver = owner.construction_for_image(image).unwrap();
    receiver.admit_selected_member_shape(&changed).unwrap();
    let original_type = owner
        .records()
        .type_record(nested.aggregate_type())
        .unwrap();
    assert!(
        Arc::ptr_eq(
            &original_type,
            &receiver
                .records()
                .type_record(nested.aggregate_type())
                .unwrap()
        ),
        "the conflicting member view must not depend on changing the interned Type Arc"
    );
    assert!(matches!(receiver.admit_selected_member_shape(&candidate),
        Err(SemanticInputError::ChangedAggregate(id)) if id == nested.definition().id));
    assert!(Arc::ptr_eq(
        &receiver
            .records()
            .aggregate_record(nested.definition().id)
            .unwrap(),
        changed.definition()
    ));
    assert!(Arc::ptr_eq(
        &receiver
            .records()
            .aggregate_record(source.definition().id)
            .unwrap(),
        source.definition()
    ));
}

fn candidate(
    owner: &SemanticStoreOwner,
    source: &SelectedMemberShape,
    scalar: TypeId,
    name: &str,
) -> SelectedMemberShape {
    let mut fields = source.definition().as_ref().clone();
    let mut field = crate::default_field(scalar);
    field.initialization = crate::FieldInitializationSpec::AwaitingOwner(
        crate::AggregateMemberInitializerOccurrence::TokenRange(TextRange::new(91, 103)),
    );
    crate::append_test_field(&mut fields, (name.into(), field, Vec::new()));
    let mut construction = owner.compose_member_shape(source).unwrap();
    construction.set_template_fields(template_fields(&fields));
    construction
        .finish([&owner.records().selected_values([scalar], []).unwrap()])
        .unwrap()
}

#[test]
fn selected_namespace_members_wait_for_types_and_refine_without_pin_replacement() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let mut fields = source.definition().as_ref().clone();
    for name in ["first", "second"] {
        let mut field = crate::default_field(scalar);
        field.ty = crate::FieldTypeSpec::AwaitingOwner;
        crate::append_test_field(&mut fields, (name.into(), field, Vec::new()));
    }
    let first = fields
        .template_fields()
        .unwrap()
        .get("first")
        .unwrap()
        .identity;
    let second = fields
        .template_fields()
        .unwrap()
        .get("second")
        .unwrap()
        .identity;
    let mut builder = owner.compose_member_shape(&source).unwrap();
    builder.set_template_fields(template_fields(&fields));
    let namespace = builder.finish_namespace().unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    construction
        .admit_selected_member_namespace(&namespace)
        .unwrap();
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([1; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let records = construction.records();
    assert!(
        matches!(crate::MemberPath::select(&records, source.aggregate_type(), "first", origin, None),
        Err(crate::MemberSelectionError::PendingMember { member, .. }) if member == first)
    );
    let selected = owner
        .select_member_type(&namespace, first, Some(scalar), [&owner
            .records()
            .selected_values([scalar], [])
            .unwrap()])
        .unwrap();
    construction.admit_selected_member_type(&selected).unwrap();
    let path = crate::MemberPath::select(&records, source.aggregate_type(), "first", origin, None)
        .unwrap()
        .expect("the original member type has completed");
    assert_eq!(path.target_type(&records, None).unwrap(), scalar);
    assert!(
        matches!(crate::MemberPath::select(&records, source.aggregate_type(), "second", origin, None),
        Err(crate::MemberSelectionError::PendingMember { member, .. }) if member == second)
    );
    let suppressed = owner
        .select_member_type(&namespace, second, None, [])
        .unwrap();
    construction
        .admit_selected_member_type(&suppressed)
        .unwrap();
    assert!(
        crate::MemberPath::select(&records, source.aggregate_type(), "second", origin, None)
            .unwrap()
            .is_none()
    );
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let conflict = owner
        .select_member_type(&namespace, first, Some(byte), [&owner
            .records()
            .selected_values([byte], [])
            .unwrap()])
        .unwrap();
    assert!(matches!(construction.admit_selected_member_type(&conflict),
        Err(SemanticInputError::ChangedAggregate(id)) if id == source.definition().id));
    let shape = owner
        .complete_member_namespace(&namespace, &[selected, suppressed], [&owner
            .records()
            .selected_values([scalar], [])
            .unwrap()])
        .unwrap();
    drop(records);
    construction.admit_selected_member_shape(&shape).unwrap();
    let records = construction.records();
    let record = records.aggregate_record(shape.definition().id).unwrap();
    assert!(Arc::ptr_eq(&record, shape.definition()));
    assert_eq!(record.template_fields().unwrap().members().len(), 2);
    let receipt = records.input_receipt();
    let frozen = construction.freeze_selected(&receipt).unwrap();
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(record.id).unwrap(),
        &record
    ));
}

#[test]
fn composed_namespace_keeps_lexical_predecessor_private() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let (dependency, _) = source_shape_named(&owner, "Independent", 64994);
    let id = source.definition().id;
    let writer = owner
        .edit_source_members(id, &owner.records().input_receipt())
        .unwrap();
    let image = Arc::new(owner.snapshot());
    let checking = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = checking.records();
    let dependency_id = dependency.definition().id;
    let backing = image.aggregates().get(dependency_id).unwrap();
    let observed = records.aggregate_record(dependency_id).unwrap();
    assert!(Arc::ptr_eq(backing, &observed));
    let dependency_input = records.input_receipt();
    let lexical = writer
        .selected_member_namespace(source.aggregate_type(), &dependency_input)
        .unwrap();
    let seed = lexical.definition().template_fields().unwrap().members()[0].identity;
    let scalar_input = owner.records().selected_values([scalar], []).unwrap();
    let selected = owner
        .select_member_type(&lexical, seed, Some(scalar), [&scalar_input])
        .unwrap();
    let shape = owner
        .complete_member_namespace(&lexical, &[selected], [])
        .unwrap();
    assert!(shape.uses_namespace(&lexical));
    let mut fields = shape.definition().as_ref().clone();
    let mut field = crate::default_field(scalar);
    field.ty = crate::FieldTypeSpec::AwaitingOwner;
    crate::append_test_field(&mut fields, ("contributed".into(), field, Vec::new()));
    let issue = || {
        let mut builder = owner.compose_member_shape(&shape).unwrap();
        builder.set_template_fields(template_fields(&fields));
        builder.finish_namespace().unwrap()
    };
    let composed = issue();
    let sibling = issue();
    assert!(
        composed
            .definition()
            .same_member_shape(sibling.definition())
    );
    let reader = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let accepted = reader.admit_selected_member_namespace(&composed).unwrap();
    assert!(
        matches!(accepted.source_members.get(&SourceReadKey::SelectedNamespace(id)),
        Some(SourceRead::SelectedNamespace(selected)) if selected.same_selection(&composed))
    );
    let dependency_key = SourceReadKey::ImageAggregate(dependency.definition().id);
    let original = dependency_input
        .source_members
        .get(&dependency_key)
        .unwrap();
    assert!(
        accepted
            .source_members
            .get(&dependency_key)
            .is_some_and(|read| read.same_facet(original))
    );
    assert!(matches!(reader.admit_selected_member_namespace(&sibling),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id));
    reader.admit_selected_member_namespace(&composed).unwrap();

    let contributed = composed
        .definition()
        .template_fields()
        .unwrap()
        .get("contributed")
        .unwrap()
        .identity;
    let field = owner
        .select_member_type(&composed, contributed, Some(scalar), [&scalar_input])
        .unwrap();
    let completed = owner
        .complete_member_namespace(&composed, &[field], [&accepted])
        .unwrap();
    // Test projection with a namespace-only receipt: its dependency is held
    // by the namespace issuer, not independently listed in the outer receipt.
    let composition = CompletedMemberComposition {
        definition: Arc::clone(completed.definition()),
        shape: completed.clone(),
    };
    let mut exact = lexical.read_receipt();
    exact.source_members.remove(&dependency_key);
    use super::super::image_records::FrameFacetDependencies;
    let mut dependencies = FrameFacetDependencies::default();
    let projected =
        super::super::image_records::project_frame_facets(&exact, &composition, &mut dependencies)
            .unwrap();
    assert!(
        !projected
            .source_members
            .contains_key(&SourceReadKey::SelectedNamespace(id))
    );
    assert!(dependencies.receipts.iter().any(|input| {
        input
            .source_members
            .get(&dependency_key)
            .is_some_and(|read| read.same_facet(original))
    }));
    assert!(
        super::super::image_records::project_frame_facets(
            &sibling.read_receipt(),
            &composition,
            &mut FrameFacetDependencies::default(),
        )
        .is_none()
    );
    let successor = owner.construction_for_image(image).unwrap();
    let receipt = successor.admit_selected_member_shape(&completed).unwrap();
    assert!(
        matches!(receipt.source_members.get(&SourceReadKey::SelectedNamespace(id)),
        Some(SourceRead::SelectedNamespace(selected)) if selected.same_selection(&composed))
    );
    assert!(
        receipt
            .source_members
            .get(&dependency_key)
            .is_some_and(|read| read.same_facet(original))
    );
}

#[test]
fn completed_shape_replays_its_exact_namespace_against_published_backing() {
    assert_completed_shape_namespace_replay(false);
}

#[test]
fn original_initializer_transfers_its_paired_frame_without_fabricating_content() {
    let owner = SemanticStoreOwner::new();
    let (source, _) = source_shape(&owner);
    let issue = || {
        let names = owner
            .compose_member_shape(&source)
            .unwrap()
            .finish_namespace()
            .unwrap();
        let shape = owner.complete_member_namespace(&names, &[], []).unwrap();
        (names, shape)
    };
    let (names, shape) = issue();
    let (_, other) = issue();
    assert!(Arc::ptr_eq(names.definition(), shape.definition()));
    let mut definition = shape.definition().as_ref().clone();
    definition.source_complete = true;
    let completed = Arc::new(definition);
    let id = completed.id;
    owner
        .publish_composed_members(
            &shape,
            Arc::clone(&completed),
            || Ok::<_, ()>(()),
            |_, _| {},
        )
        .unwrap();

    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let lexical = construction.admit_selected_member_shape(&shape).unwrap();
    let records = construction.records();
    assert!(Arc::ptr_eq(
        &records.aggregate_record(id).unwrap(),
        &completed
    ));
    let mut operand = records.input_receipt();
    operand.merge_selected(&lexical).unwrap();
    assert!(operand.observes_selected_member_namespace(&names));
    assert!(operand.observes_selected_member_shape(&shape));
    assert!(operand.pins_aggregate(&completed));
    assert!(!operand.contains_source_content(id));
    let image = construction.freeze_selected(&operand).unwrap();
    let scope = construction
        .resume_selected_record_scope(&image, &operand)
        .unwrap();
    let prefix = construction.record_scope().unwrap().input_receipt();

    assert!(
        matches!(construction.prepare_scoped_receipts(&scope, &prefix, [&operand]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id)
    );
    assert!(
        matches!(construction.prepare_checked_initializer_transfer(&scope, &prefix, &lexical),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id)
    );
    let mut crossed = operand.clone();
    crossed.source_members.insert(
        super::source_members::SourceReadKey::SelectedShape(id),
        super::source_members::SourceRead::SelectedShape(other),
    );
    assert!(
        matches!(construction.prepare_checked_initializer_transfer(&scope, &prefix, &crossed),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id)
    );
    let admitted = construction
        .prepare_checked_initializer_transfer(&scope, &prefix, &operand)
        .unwrap()
        .commit();
    assert!(admitted.pins_aggregate(&completed));
    assert!(!admitted.contains_source_content(id));
    assert!(!admitted.observes_selected_member_shape(&shape));
    assert!(!admitted.observes_selected_member_namespace(&names));
}

#[test]
fn scoped_composition_reuses_only_its_issuing_namespace_over_the_completed_pin() {
    assert_completed_shape_namespace_replay(true);
}

fn assert_completed_shape_namespace_replay(scoped: bool) {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let mut fields = source.definition().as_ref().clone();
    let mut field = crate::default_field(scalar);
    field.ty = crate::FieldTypeSpec::AwaitingOwner;
    crate::append_test_field(&mut fields, ("contributed".into(), field, Vec::new()));
    let member = fields
        .template_fields()
        .unwrap()
        .get("contributed")
        .unwrap()
        .identity;
    let issue = || {
        let mut builder = owner.compose_member_shape(&source).unwrap();
        builder.set_template_fields(template_fields(&fields));
        builder.finish_namespace().unwrap()
    };
    let namespace = issue();
    let unrelated = issue();
    assert!(
        namespace
            .definition()
            .same_member_shape(unrelated.definition())
    );
    let inputs = owner.records().selected_values([scalar], []).unwrap();
    let checked = owner
        .select_member_type(&namespace, member, Some(scalar), [&inputs])
        .unwrap();
    let shape = owner
        .complete_member_namespace(&namespace, &[checked], [&inputs])
        .unwrap();
    assert!(shape.uses_namespace(&namespace));
    assert!(!shape.uses_namespace(&unrelated));
    let mut completed = shape.definition().as_ref().clone();
    completed.source_complete = true;
    let completed = Arc::new(completed);
    let proof = std::cell::OnceCell::new();
    owner
        .publish_composed_members(
            &shape,
            Arc::clone(&completed),
            || Ok::<_, ()>(()),
            |issued, _| proof.set(issued).unwrap(),
        )
        .unwrap();

    let image = Arc::new(owner.snapshot());
    let pinned = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let id = completed.id;
    assert!(Arc::ptr_eq(
        &pinned.records().aggregate_record(id).unwrap(),
        &completed
    ));
    assert!(matches!(pinned.admit_selected_member_shape(&shape),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id));
    if scoped {
        let reader = pinned.records();
        let retained = reader.input_receipt();
        let selected = pinned
            .prepare_scoped_member_composition(&reader, &retained, proof.get().unwrap())
            .unwrap()
            .commit();
        assert!(Arc::ptr_eq(
            &reader.aggregate_record(id).unwrap(),
            &completed
        ));
        assert!(
            matches!(pinned.prepare_scoped_receipts(&reader, &selected, [&unrelated.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id)
        );
        return;
    }
    // Replay authenticates the exact Shape without displacing published composition.
    let replay = owner.construction_for_image(image).unwrap();
    assert!(!namespace.admits_backing(&completed));
    assert!(matches!(replay.admit_selected_member_namespace(&unrelated),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id));
    replay.admit_selected_member_shape(&shape).unwrap();
    assert!(Arc::ptr_eq(
        &replay.records().aggregate_record(id).unwrap(),
        &completed
    ));
    assert!(matches!(replay.admit_selected_member_namespace(&unrelated),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id));
}

#[test]
fn enum_namespace_precedes_values_without_granting_checked_shape() {
    let owner = SemanticStoreOwner::new();
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "Pending_Enum".into(),
            source_fingerprint: 65001,
        })
        .unwrap();
    draft.set_source(AggregateSourceId::new(65001, TextRange::new(0, 80)));
    let backing = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    draft.definition_mut().underlying = Some(backing);
    let ty = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: Vec::new(),
    });
    let id = draft.id();
    draft.publish(owner.records().input_receipt()).unwrap();
    let selected = owner.records().selected_values([ty, backing], []).unwrap();
    let draft = owner.edit_source_members(id, &selected).unwrap();
    let namespace = draft.selected_member_namespace(ty, &selected).unwrap();
    assert!(draft.owns_member_namespace(&namespace));
    assert_eq!(namespace.aggregate_type(), ty);
    assert_eq!(namespace.definition().underlying, Some(backing));
    assert!(matches!(
        namespace.definition().enum_members(),
        Err(crate::MemberProductUnavailable::Pending)
    ));
    let checking = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert_eq!(checking.records().selected_enum_backing_type(ty), None);
    checking
        .admit_selected_member_namespace(&namespace)
        .unwrap();
    let scalar = checking.record_scope().unwrap();
    assert_eq!(scalar.enum_backing_type(ty), Some(backing));
    assert!(
        !scalar
            .input_receipt()
            .observes_selected_member_namespace(&namespace)
    );
    assert_eq!(scalar.selected_enum_backing_type(ty), Some(backing));
    assert!(
        scalar
            .input_receipt()
            .observes_selected_member_namespace(&namespace)
    );
    assert!(matches!(
        draft.selected_member_shape(ty, &selected),
        Err(SemanticInputError::MemberProductUnavailable {
            aggregate,
            error: crate::MemberProductUnavailable::Pending,
        }) if aggregate == draft.id()
    ));
    assert!(!namespace.definition().source_complete);
}

#[test]
fn enum_backing_read_leaves_incomplete_image_free_to_admit_shape() {
    use super::super::source_members::SourceReadKey;

    let owner = SemanticStoreOwner::new();
    let source = AggregateSourceId::new(65029, TextRange::new(0, 80));
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::EnumFlags,
            qualified_name: "Flags_Before_Shape".into(),
            source_fingerprint: 65029,
        })
        .unwrap();
    draft.set_source(source);
    let id = draft.id();
    let backing = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    draft.definition_mut().underlying = Some(backing);
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    draft.publish(owner.records().input_receipt()).unwrap();
    let image = Arc::new(owner.snapshot());
    let checking = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let reader = checking.records();

    assert_eq!(reader.enum_backing_type(ty), Some(backing));
    assert!(reader.finalized_aggregate_record(id).is_none());
    assert!(matches!(reader.closed_source_content_read(id),
        Ok(Some(crate::SourceContentRead::Pending(need))) if need.aggregate_id() == id));
    let mut prefix = reader.input_receipt();
    let image_key = SourceReadKey::ImageAggregate(id);
    assert!(!prefix.source_members.contains_key(&image_key));
    assert!(!prefix.aggregate_ids().any(|aggregate| aggregate == id));

    let member = owner.intern_constant(ConstantValue::Integer(1.into()));
    let inputs = owner
        .records()
        .selected_values([ty, backing], [member])
        .unwrap();
    let mut writer = owner.edit_source_members(id, &inputs).unwrap();
    let mut members = crate::EnumMemberBuilder::new();
    members
        .push(crate::test_support::synthetic_compiler_owned_enum_member(
            source, 0, "FIRST", member,
        ))
        .unwrap();
    writer.definition_mut().enum_members = crate::EnumMemberPublication::complete(members);
    let shape = writer.selected_member_shape(ty, &inputs).unwrap();
    assert!(!shape.definition().source_complete);
    let receipt = shape.read_receipt();
    let admission = checking
        .prepare_scoped_receipts(&reader, &prefix, [&receipt])
        .expect("a backing read does not select a second record");
    prefix.merge_selected(admission.receipt()).unwrap();
    admission.commit();
    let frozen = checking.freeze_selected(&prefix).unwrap();
    assert!(Arc::ptr_eq(
        &checking.records().finalized_aggregate_record(id).unwrap(),
        shape.definition(),
    ));
    let mut layouts = crate::LayoutStore::new();
    let layout = layouts
        .layout_of_image(
            &frozen.image_records().for_body_layout(),
            ty,
            &crate::TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!((layout.size, layout.align), (4, 4));

    let pinned = owner.construction_for_image(image).unwrap();
    let reader = pinned.records();
    let shell = reader.aggregate_record(id).unwrap();
    assert!(!shell.source_complete);
    let prefix = reader.input_receipt();
    assert!(prefix.source_members.contains_key(&image_key));
    assert!(matches!(
        pinned.prepare_scoped_receipts(&reader, &prefix, [&receipt]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
}

#[test]
fn enum_placement_keeps_backing_but_enum_value_read_fences_republication() {
    let owner = SemanticStoreOwner::new();
    let source = AggregateSourceId::new(65019, TextRange::new(0, 80));
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "Placement_Enum".into(),
            source_fingerprint: 65019,
        })
        .unwrap();
    draft.set_source(source);
    let id = draft.id();
    let backing = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    draft.definition_mut().underlying = Some(backing);
    let first = owner.intern_constant(ConstantValue::Integer(1.into()));
    let second = owner.intern_constant(ConstantValue::Integer(2.into()));
    let members = |new| {
        let mut members = crate::EnumMemberBuilder::new();
        members
            .push(crate::test_support::synthetic_compiler_owned_enum_member(
                source, 0, "FIRST", first,
            ))
            .unwrap();
        if new {
            members
                .push(crate::test_support::synthetic_compiler_owned_enum_member(
                    source, 1, "SECOND", second,
                ))
                .unwrap();
        }
        crate::EnumMemberPublication::complete(members)
    };
    draft.definition_mut().enum_members = members(false);
    draft.publish(owner.records().input_receipt()).unwrap();

    let reads = owner.records();
    let before = reads.aggregate_record(id).unwrap();
    assert_eq!(before.enum_member_value("FIRST"), Ok(Some(first)));
    assert_eq!(before.enum_member_value("SECOND"), Ok(None));
    let value_read = reads.input_receipt();
    let checking = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let image = checking
        .freeze_selected(&checking.records().input_receipt())
        .unwrap();
    let layout = image.placed_value_layout_receipt(id).unwrap();
    assert!(layout.aggregates.is_empty());
    assert!(layout.source_members.is_empty());
    assert_eq!(layout.nominal_aggregates[0].0, id);
    assert_eq!(layout.types[0].0, backing);

    let mut writer = owner.edit_aggregate(id, &value_read).unwrap();
    writer.definition_mut().enum_members = members(true);
    writer.definition_mut().source_complete = true;
    writer.publish(value_read.clone()).unwrap();
    assert_eq!(
        owner
            .records()
            .aggregate_record(id)
            .unwrap()
            .enum_member_value("SECOND"),
        Ok(Some(second))
    );
    assert_eq!(
        owner.authenticates(&value_read),
        Err(SemanticInputError::ChangedAggregate(id))
    );
}

#[test]
fn closed_content_authenticates_the_shape_retained_by_its_writer() {
    let owner = SemanticStoreOwner::new();
    let content_only_type = owner.intern_type(Type::Primitive(PrimitiveType::S16));
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Content_Shape".into(),
            source_fingerprint: 65002,
        })
        .unwrap();
    initial.set_source(AggregateSourceId::new(65002, TextRange::new(0, 80)));
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let mut pending_field = crate::default_field(scalar);
    pending_field.ty = crate::FieldTypeSpec::AwaitingOwner;
    crate::append_test_field(
        initial.definition_mut(),
        ("seed".into(), pending_field, Vec::new()),
    );
    let id = initial.id();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    initial.publish(owner.records().input_receipt()).unwrap();
    let mut writer = owner
        .edit_source_members(id, &owner.records().input_receipt())
        .unwrap();
    let selected = owner.records().selected_values([ty, scalar], []).unwrap();
    let namespace = writer.selected_member_namespace(ty, &selected).unwrap();
    let member = namespace.definition().template_fields().unwrap().members()[0].identity;
    let field = owner
        .select_member_type(&namespace, member, Some(scalar), [&selected])
        .unwrap();
    let shape = owner
        .complete_member_namespace(&namespace, std::slice::from_ref(&field), [&selected])
        .unwrap();
    let replacement = owner
        .complete_member_namespace(&namespace, &[field], [&selected])
        .unwrap();
    assert!(!Arc::ptr_eq(shape.definition(), replacement.definition()));
    assert!(
        shape
            .definition()
            .same_member_shape(replacement.definition())
    );
    writer
        .definition_mut()
        .set_template_field_type(member, scalar)
        .unwrap();
    writer.definition_mut().source_complete = true;
    let source = owner.snapshot();
    let candidate = owner
        .construction_for_image(Arc::new(source.clone()))
        .unwrap();
    let body = owner.construction_for_image(Arc::new(source)).unwrap();
    body.admit_selected_values(&selected).unwrap();
    body.admit_selected_member_shape(&shape).unwrap();
    let body_records = body.records();
    assert!(Arc::ptr_eq(
        &body_records.aggregate_record(id).unwrap(),
        shape.definition()
    ));
    let body_pending = body_records
        .source_content_pending_read(id)
        .unwrap()
        .unwrap();
    let selected = candidate.admit_selected_values(&selected).unwrap();
    let proof = candidate.admit_selected_member_shape(&shape).unwrap();
    let reader = candidate.records();
    let preceding = reader.aggregate_record(id).unwrap();
    assert!(Arc::ptr_eq(&preceding, shape.definition()));
    assert!(!preceding.source_complete);
    let shape_only = candidate.freeze_selected(&reader.input_receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &shape_only.image_records().aggregate_record(id).unwrap(),
        &preceding,
    ));
    let pending = reader.source_content_pending_read(id).unwrap().unwrap();
    let mut closed_inputs = selected.clone();
    closed_inputs
        .merge_selected(&reader.selected_values([content_only_type], []).unwrap())
        .unwrap();
    let mut prepared = owner
        .prepare_checked_source_members(writer, &closed_inputs, &proof)
        .unwrap_or_else(|refused| panic!("checked Content: {}", refused.reason));
    let admitted = owner.admit_source_members(&mut prepared).unwrap();
    assert!(admitted.authenticates_content(&namespace, &shape));
    assert!(!admitted.authenticates_content(&namespace, &replacement));
    let applied = admitted.apply();
    let crate::SourceMemberPublication::ClosedMembers(content) = applied.publication() else {
        panic!("expected a closed source Content publication");
    };
    applied.release();
    body.prepare_source_content(&body_records, &body_pending, &content)
        .expect("the body reads the same closed publication on its own source image")
        .commit();
    let body_receipt = body_records.input_receipt();
    assert!(body_receipt.contains_source_content(id));
    let body = body.freeze_selected(&body_receipt).unwrap();

    assert!(!content.proves_aggregate_transition(replacement.definition()));
    let mut unrelated_completed = preceding.as_ref().clone();
    unrelated_completed.source_complete = true;
    assert!(!content.proves_aggregate_transition(&unrelated_completed));
    candidate
        .prepare_source_content(&reader, &pending, &content)
        .unwrap()
        .commit();
    let Some(crate::SourceContentRead::Ready(ready)) = reader.source_content_read(id).unwrap()
    else {
        panic!("the reader of the writer's Shape must observe its completed Content");
    };
    assert!(Arc::ptr_eq(&ready, content.definition()));
    let selected = reader.input_receipt();
    assert!(selected.contains_source_content(id));
    assert!(!selected.aggregate_ids().any(|aggregate| aggregate == id));
    use super::super::source_members::{SourceRead, SourceReadKey};
    let shape_key = SourceReadKey::SelectedShape(id);
    let mut retained = selected.clone();
    retained
        .source_members
        .insert(shape_key, SourceRead::SelectedShape(shape.clone()));
    let mut returned = selected.clone();
    returned.source_members.remove(&shape_key);
    returned.aggregates.push((id, Arc::clone(&ready)));
    {
        // A caller can retain the writer's proven Content without having
        // replaced the exact Shape already pinned by this physical reader.
        let mut pins = reader.aggregates.lock().unwrap();
        pins.insert(id, Arc::clone(&preceding));
    }
    let joined = candidate
        .prepare_scoped_receipts(&reader, &retained, [&returned])
        .expect("the returned whole pin is already covered by the Shape's Content");
    assert!(
        !joined
            .receipt()
            .aggregate_ids()
            .any(|aggregate| aggregate == id)
    );
    drop(joined);
    assert!(Arc::ptr_eq(
        reader.aggregates.lock().unwrap().get(&id).unwrap(),
        &preceding
    ));
    let mut different_layout = ready.as_ref().clone();
    different_layout
        .set_template_field_type(member, content_only_type)
        .unwrap();
    assert!(!ready.same_member_shape(&different_layout));
    returned.aggregates[0].1 = Arc::new(different_layout);
    assert!(matches!(
        candidate.prepare_scoped_receipts(&reader, &retained, [&returned]),
        Err(SemanticInputError::ChangedAggregate(aggregate)) if aggregate == id
    ));

    let namespace_receipt = namespace.read_receipt();
    let namespace_key = SourceReadKey::SelectedNamespace(id);
    {
        // Mirror a scoped receiver that already selected Content and its exact whole record.
        let mut pins = reader.aggregates.lock().unwrap();
        pins.source.remove(&SourceReadKey::SelectedShape(id));
        pins.insert(id, Arc::clone(&ready));
    }
    let observed = candidate
        .prepare_scoped_receipts(&reader, &selected, [&namespace_receipt])
        .unwrap();
    assert!(
        observed
            .receipt()
            .source_members
            .get(&namespace_key)
            .is_none()
    );
    drop(observed);
    let transferred = candidate
        .prepare_initializer_transfer(&reader, [(&namespace_receipt, true)])
        .expect("the committed writer provides the initializer's exact namespace proof");
    let selected_transfer = transferred.receipt();
    assert!(selected_transfer.contains_source_content(id));
    assert!(
        !selected_transfer
            .source_members
            .contains_key(&namespace_key)
    );
    let sealed = transferred.freeze_selected(selected_transfer).unwrap();
    assert!(Arc::ptr_eq(
        &sealed.image_records().aggregate_record(id).unwrap(),
        &ready,
    ));
    drop(transferred);
    assert!(matches!(
        candidate.prepare_initializer_transfer(&reader, [(&namespace_receipt, false)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let mut crossed = namespace.clone();
    crossed.definition = Arc::new(namespace.definition().as_ref().clone());
    assert!(!namespace.same_selection(&crossed));
    assert!(
        matches!(candidate.prepare_scoped_receipts(&reader, &selected, [&crossed.read_receipt()]), Err(SemanticInputError::ChangedAggregate(aggregate)) if aggregate == id)
    );
    assert!(matches!(
        candidate.prepare_initializer_transfer(&reader, [(&crossed.read_receipt(), true)]),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let mut without_content = selected.clone();
    without_content
        .source_members
        .remove(&SourceReadKey::Content(id));
    let missing = candidate
        .prepare_scoped_receipts(&reader, &without_content, [&namespace_receipt])
        .err();
    assert!(missing.is_some(), "unproved namespace was admitted");
    assert!(Arc::ptr_eq(
        reader.aggregates.lock().unwrap().get(&id).unwrap(),
        &ready
    ));
    {
        let mut pins = reader.aggregates.lock().unwrap();
        pins.insert(id, Arc::new(ready.as_ref().clone()));
    }
    assert!(
        matches!(candidate.prepare_scoped_receipts(&reader, &selected, [&namespace_receipt]), Err(SemanticInputError::ChangedAggregate(aggregate)) if aggregate == id)
    );
    {
        let mut pins = reader.aggregates.lock().unwrap();
        pins.insert(id, Arc::clone(&ready));
    }
    assert!(Arc::ptr_eq(&reader.aggregate_record(id).unwrap(), &ready));
    let key = SourceReadKey::SelectedShape(id);
    let mut paired = selected.clone();
    let lexical_shape = shape.clone();
    let unrelated_shape = replacement.clone();
    paired
        .source_members
        .insert(key, SourceRead::SelectedShape(shape));
    let exact = candidate.prepare_selected_receipts([&paired]).unwrap();
    exact.freeze_selected(exact.receipt()).unwrap();
    drop(exact);
    paired
        .source_members
        .insert(key, SourceRead::SelectedShape(replacement));
    assert!(matches!(candidate.prepare_selected_receipts([&paired]),
        Err(SemanticInputError::ChangedAggregate(aggregate)) if aggregate == id));
    let frozen = candidate.freeze_selected(&selected).unwrap();
    let lexical_content = selected.clone();
    let mut companion = frozen.image_records().selected_values([], []).unwrap();
    companion
        .aggregates
        .push((id, Arc::clone(content.definition())));
    let (extended, extended_receipt) = frozen
        .extend_selected(&owner, &selected, [], [&companion])
        .unwrap();
    extended.authenticates(&extended_receipt).unwrap();
    assert!(extended_receipt.contains_source_content(id));
    assert!(
        !extended_receipt
            .aggregate_ids()
            .any(|aggregate| aggregate == id)
    );
    companion.aggregates[0].1 = Arc::new(unrelated_completed);
    assert!(
        matches!(frozen.extend_selected(&owner, &selected, [], [&companion]),
        Err(SemanticInputError::ChangedAggregate(aggregate)) if aggregate == id)
    );
    let image_records = frozen.image_records();
    assert!(Arc::ptr_eq(
        &image_records.aggregate_record(id).unwrap(),
        content.definition(),
    ));
    let stores = image_records
        .selected_stores([ty, scalar], [], [id])
        .unwrap();
    assert!(Arc::ptr_eq(
        stores.aggregates().get(id).unwrap(),
        content.definition()
    ));
    assert!(Arc::ptr_eq(
        &shape_only.image_records().aggregate_record(id).unwrap(),
        &preceding,
    ));

    // A newly selected writer can close an unchanged definition, but the
    // existing Content's predecessor is still the first writer's Shape.
    let current = owner.records().aggregate_record(id).unwrap();
    let writer = owner
        .edit_source_members(id, &owner.records().input_receipt())
        .unwrap();
    let selected = owner.records().selected_values([ty, scalar], []).unwrap();
    let namespace = writer.selected_member_namespace(ty, &selected).unwrap();
    let field = owner
        .select_member_type(&namespace, member, Some(scalar), [&selected])
        .unwrap();
    let shape = owner
        .complete_member_namespace(&namespace, &[field], [&selected])
        .unwrap();
    assert!(Arc::ptr_eq(&current, shape.definition()));
    let candidate = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let selected = candidate.admit_selected_values(&selected).unwrap();
    let proof = candidate.admit_selected_member_shape(&shape).unwrap();
    let mut prepared = owner
        .prepare_checked_source_members(writer, &selected, &proof)
        .unwrap_or_else(|refused| {
            panic!("checked Content for unchanged record: {}", refused.reason)
        });
    let admitted = owner.admit_source_members(&mut prepared).unwrap();
    assert!(admitted.authenticates_content(&namespace, &shape));
    admitted.apply().release();

    let physical = owner
        .compose_member_shape(&lexical_shape)
        .unwrap()
        .finish([])
        .unwrap();
    let mut definition = physical.definition().as_ref().clone();
    definition.source_complete = true;
    let issued = std::cell::OnceCell::new();
    owner
        .publish_composed_members(
            &physical,
            Arc::new(definition),
            || Ok::<_, ()>(()),
            |proof, _| issued.set(proof).unwrap(),
        )
        .unwrap();
    let proof = issued.get().unwrap();
    let frame = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let physical_record = frame.records().aggregate_record(id).unwrap();
    assert!(Arc::ptr_eq(&physical_record, proof.definition()));
    let emitted = frame.records().input_receipt();
    let frame = frame.freeze_selected(&emitted).unwrap();
    frozen.authenticates(&lexical_content).unwrap();
    frame.authenticates(&emitted).unwrap();
    assert!(
        emitted.aggregates.iter().any(|(aggregate, record)| {
            *aggregate == id && Arc::ptr_eq(record, &physical_record)
        })
    );
    assert!(proof.retains_lexical_content(&content));
    assert!(
        content
            .selected_inputs()
            .types
            .iter()
            .any(|(ty, _)| *ty == content_only_type)
    );
    assert!(!emitted.types.iter().any(|(ty, _)| *ty == content_only_type));
    let content_key = SourceReadKey::Content(id);
    let read = lexical_content.source_members.get(&content_key).unwrap();
    assert!(
        frozen
            .aggregate_pins
            .source
            .get(&content_key)
            .is_some_and(|pin| pin.same_facet(read)),
        "the lexical image must select the same Content read as its receipt"
    );
    assert!(frozen.aggregate_pins.get(&id).is_none());
    assert!(
        lexical_content
            .aggregates
            .iter()
            .all(|(aggregate, _)| *aggregate != id)
    );
    assert!(
        !frozen
            .aggregate_pins
            .source
            .conflicts_with_completed_record_except_content(&physical_record, Some(read))
    );
    assert!(
        !lexical_content
            .source_members
            .conflicts_with_completed_record_except_content(&physical_record, Some(read))
    );
    let joined = frozen
        .join_emitted_frame_inputs(&owner, &lexical_content, &frame, &emitted, id)
        .expect("the emitted frame retains this exact lexical Content predecessor");
    joined.authenticates().unwrap();

    // A physical member read can have both the emitted frame already pinned
    // and the original lexical Content retained in its read prefix.
    let read_placement = |image: &SemanticConstructionImage| {
        let construction = image.fork_for_construction(&owner).unwrap();
        let records = construction.record_scope().unwrap();
        {
            let mut pins = records.aggregates.lock().unwrap();
            pins.insert(id, Arc::clone(&physical_record));
            pins.source.insert(content_key, read.clone());
        }
        let placement = records.captured_composed_placement(id, ty).unwrap();
        assert!(records.input_receipt().contains_source_content(id));
        placement
    };
    assert!(Arc::ptr_eq(
        &read_placement(&frame).unwrap(),
        &physical_record
    ));

    assert!(!Arc::ptr_eq(&frozen.source, &body.source));
    assert!(
        body_receipt
            .source_members
            .get(&content_key)
            .unwrap()
            .content_publication()
            .unwrap()
            .same_publication(&content)
    );
    let physical_entry = frame
        .join_emitted_frame_inputs(&owner, &emitted, &frame, &emitted, id)
        .unwrap();
    let (late, selected) = physical_entry
        .extend_bodies(&owner, [(&body, &body_receipt)])
        .expect("an authenticated body may be the first lexical frame reader");
    late.authenticates(&selected).unwrap();
    assert!(selected.type_ids().any(|ty| ty == content_only_type));
    assert!(!selected.contains_source_content(id));
    assert!(Arc::ptr_eq(
        &late.image_records().aggregate_record(id).unwrap(),
        &physical_record
    ));
    assert!(
        physical_entry
            .extend_executable_inputs(&owner, [(None, &body_receipt)])
            .is_err()
    );
    let (output, selected) = joined
        .extend_bodies(&owner, [(&body, &body_receipt)])
        .unwrap();
    output.authenticates(&selected).unwrap();
    assert!(selected.type_ids().any(|ty| ty == content_only_type));
    assert!(!selected.contains_source_content(id));
    assert!(Arc::ptr_eq(
        &output.image_records().aggregate_record(id).unwrap(),
        &physical_record
    ));
    frozen.authenticates(&lexical_content).unwrap();
    body.authenticates(&body_receipt).unwrap();
    assert!(
        joined
            .extend_bodies(&owner, [(&frame, &body_receipt)])
            .is_err()
    );

    // Keep the emitted allocation and receipt, but give the frame a
    // different predecessor in the same owner with the same member shape.
    let mut wrong_proof = proof.clone();
    wrong_proof.shape.origin = MemberShapeOrigin::Composition {
        observed: Arc::clone(unrelated_shape.definition()),
        source: Arc::new(unrelated_shape),
    };
    let mut wrong_frame = frame.clone();
    // Composition insertion preserves the first issuer. Supply a fixture
    // facet table whose only composition is the unrelated proof.
    wrong_frame.member_facets = Arc::new(Default::default());
    Arc::make_mut(&mut wrong_frame.member_facets).insert_completed_composition(wrong_proof);
    wrong_frame.authenticates(&emitted).unwrap();
    let installed = wrong_frame.member_facets.completed_composition(id).unwrap();
    assert!(Arc::ptr_eq(installed.definition(), &physical_record));
    assert!(!installed.retains_lexical_content(&content));
    assert!(read_placement(&wrong_frame).is_none());
    assert!(matches!(
        frozen.join_emitted_frame_inputs(&owner, &lexical_content, &wrong_frame, &emitted, id),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));

    // A body can select the frame-producing Shape while retaining the exact
    // lexical Content. The original body must authenticate both observations.
    assert!(!content.closes_shape(proof.shape()));
    let mut paired_body_receipt = body.image_records().selected_values([], []).unwrap();
    paired_body_receipt.source_members.insert(
        content_key,
        body_receipt.source_members[&content_key].clone(),
    );
    paired_body_receipt
        .source_members
        .insert(key, SourceRead::SelectedShape(proof.shape().clone()));
    let mut paired_body = body.clone();
    let mut facets =
        super::super::source_members::MemberFacets::from_source_contents(owner.owner_id(), [
            content,
        ])
        .unwrap();
    facets.insert_selected_shape(proof.shape().clone());
    paired_body.member_facets = Arc::new(facets);
    paired_body.aggregate_pins.source = paired_body_receipt.source_members.clone();
    paired_body.authenticates(&paired_body_receipt).unwrap();
    let (output, selected) = joined
        .extend_bodies(&owner, [(&paired_body, &paired_body_receipt)])
        .expect("both proofs belong to the same emitted frame");
    output.authenticates(&selected).unwrap();
    assert!(!selected.contains_source_content(id));
    assert!(Arc::ptr_eq(
        &output.image_records().aggregate_record(id).unwrap(),
        &physical_record
    ));
}

#[test]
fn source_candidate_refines_its_own_pending_member_without_publishing_defaults() {
    let owner = SemanticStoreOwner::new();
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Candidate".into(),
            source_fingerprint: 64995,
        })
        .unwrap();
    initial.set_source(AggregateSourceId::new(64995, TextRange::new(0, 80)));
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let mut field = crate::default_field(scalar);
    let initializer =
        crate::AggregateMemberInitializerOccurrence::TokenRange(TextRange::new(32, 47));
    field.ty = crate::FieldTypeSpec::InferFromDefault(initializer);
    field.initialization = crate::FieldInitializationSpec::AwaitingOwner(initializer);
    crate::append_test_field(initial.definition_mut(), ("seed".into(), field, Vec::new()));
    let id = initial.id();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    initial.publish(owner.records().input_receipt()).unwrap();
    let canonical = owner.records().aggregate_record(id).unwrap();
    let mut draft = owner
        .edit_source_members(id, &owner.records().input_receipt())
        .unwrap();
    let namespace = draft
        .selected_member_namespace(ty, &owner.records().input_receipt())
        .unwrap();
    assert!(draft.owns_member_namespace(&namespace));
    let member = namespace
        .definition()
        .template_fields()
        .unwrap()
        .get("seed")
        .unwrap()
        .identity;
    let selected = owner
        .select_member_type(&namespace, member, Some(scalar), [&owner
            .records()
            .selected_values([scalar], [])
            .unwrap()])
        .unwrap();
    crate::append_test_field(
        draft.definition_mut(),
        ("later".into(), crate::default_field(scalar), Vec::new()),
    );
    assert!(!draft.owns_member_namespace(&namespace));
    let changed = draft
        .selected_member_namespace(ty, &owner.records().input_receipt())
        .unwrap();
    let later = changed
        .definition()
        .template_fields()
        .unwrap()
        .get("later")
        .unwrap()
        .identity;
    let already_known = owner
        .select_member_type(&changed, later, Some(scalar), [&owner
            .records()
            .selected_values([scalar], [])
            .unwrap()])
        .unwrap();
    assert_eq!(already_known.ty(), Some(scalar));
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    assert!(matches!(
        owner.select_member_type(
            &changed,
            later,
            Some(byte),
            [&owner.records().selected_values([byte], []).unwrap()],
        ),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    assert!(matches!(
        owner.complete_member_namespace(&changed, std::slice::from_ref(&selected), []),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id
    ));
    let shape = owner
        .complete_member_namespace(&namespace, &[selected], [])
        .unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    construction.admit_selected_member_shape(&shape).unwrap();
    let records = construction.records();
    let candidate = records.aggregate_record(id).unwrap();
    let fields = candidate.template_fields().unwrap();
    let selected_field = fields.get_by_identity(member).unwrap();
    assert_eq!(
        selected_field.payload.ty,
        crate::FieldTypeSpec::Known(scalar)
    );
    assert!(matches!(
        selected_field.payload.initialization,
        crate::FieldInitializationSpec::AwaitingOwner(_)
    ));
    assert!(!candidate.source_complete);
    assert!(Arc::ptr_eq(
        &owner.records().aggregate_record(id).unwrap(),
        &canonical
    ));
    drop(draft);
    let mut successor = owner
        .edit_source_members(id, &owner.records().input_receipt())
        .unwrap();
    assert!(!successor.owns_member_namespace(&namespace));
    let abandonment = owner.admit_source_retirement(&mut successor).unwrap();
    assert!(
        !abandonment.authenticates(&namespace),
        "a later writer cannot retire an earlier candidate's claim"
    );
}

#[test]
fn a_reissued_shape_does_not_inherit_the_abandoned_claims_read() {
    let owner = SemanticStoreOwner::new();
    let (first, scalar) = source_shape(&owner);
    // source_shape drops the first writer. The next writer issues a different
    // claim over the same installed record when the layout needs no changes.
    let id = first.definition().id;
    let inputs = owner
        .records()
        .selected_values([first.ty, scalar], [])
        .unwrap();
    let writer = owner.edit_source_members(id, &inputs).unwrap();
    let next = writer.selected_member_shape(first.ty, &inputs).unwrap();
    assert!(Arc::ptr_eq(first.definition(), next.definition()));
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let selected = construction.admit_selected_member_shape(&first).unwrap();
    assert!(selected.observes_selected_member_shape(&first));
    assert!(!selected.observes_selected_member_shape(&next));
    assert!(matches!(construction.admit_selected_member_shape(&next),
        Err(SemanticInputError::ChangedAggregate(changed)) if changed == id));
}

#[test]
fn source_writer_abandonment_preserves_the_claim_until_commit() {
    let owner = SemanticStoreOwner::new();
    let (source, _) = source_shape(&owner);
    let id = source.definition().id;
    let mut writer = owner
        .edit_source_members(id, &owner.records().input_receipt())
        .unwrap();
    drop(owner.admit_source_retirement(&mut writer).unwrap());
    assert!(matches!(
        owner.edit_source_members(id, &owner.records().input_receipt()),
        Err(SourceMemberPublicationError::Storage(ref storage)) if matches!(storage.as_ref(), AggregateWriteError::Busy(actual) if *actual == id)
    ));
    let released = owner.admit_source_retirement(&mut writer).unwrap().apply();
    drop(writer);
    released.release();
    assert!(
        owner
            .edit_source_members(id, &owner.records().input_receipt())
            .is_ok(),
        "the committed cancellation must release the original writer claim"
    );
}

#[test]
fn source_writer_issues_geometry_while_its_default_remains_owned() {
    let owner = SemanticStoreOwner::new();
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Type_Ready".into(),
            source_fingerprint: 64994,
        })
        .unwrap();
    draft.set_source(AggregateSourceId::new(64994, TextRange::new(0, 80)));
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let mut field = crate::default_field(scalar);
    field.initialization = crate::FieldInitializationSpec::AwaitingOwner(
        crate::AggregateMemberInitializerOccurrence::TokenRange(TextRange::new(32, 47)),
    );
    crate::append_test_field(draft.definition_mut(), ("seed".into(), field, Vec::new()));
    let id = draft.id();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    draft.publish(owner.records().input_receipt()).unwrap();
    let records = owner.records();
    let canonical = records.aggregate_record(id).unwrap();
    let inputs = records.selected_values([ty, scalar], []).unwrap();
    let draft = owner.edit_source_members(id, &inputs).unwrap();
    let shape = draft.selected_member_shape(ty, &inputs).unwrap();
    assert!(!shape.definition().source_complete);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    construction
        .admit_selected_receipts([&shape.read_receipt()])
        .unwrap();
    let selected = construction.records().aggregate_record(id).unwrap();
    let field = &selected.template_fields().unwrap().members()[0];
    assert_eq!(field.payload.ty, crate::FieldTypeSpec::Known(scalar));
    assert!(matches!(
        field.payload.initialization,
        crate::FieldInitializationSpec::AwaitingOwner(_)
    ));
    drop(draft);
    assert!(Arc::ptr_eq(
        &owner.records().aggregate_record(id).unwrap(),
        &canonical
    ));
}

#[test]
fn selected_shape_survives_freezing_and_receipt_admission_before_defaults() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let selected = candidate(&owner, &source, scalar, "copied");
    let canonical = owner
        .records()
        .aggregate_record(source.definition().id)
        .unwrap();
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    assert_eq!(
        construction
            .records()
            .aggregate_template(source.definition().id),
        Some(source.definition().id)
    );
    construction.admit_selected_member_shape(&selected).unwrap();
    let records = construction.records();
    let record = records.aggregate_record(selected.definition().id).unwrap();
    assert!(Arc::ptr_eq(&record, selected.definition()));
    let fields = record.template_fields().unwrap();
    assert_eq!(fields.members().len(), 2);
    assert_eq!(fields.members()[1].name, "copied");
    assert_eq!(
        fields.members()[1].payload.ty,
        crate::FieldTypeSpec::Known(scalar)
    );
    assert!(matches!(
        fields.members()[1].payload.initialization,
        crate::FieldInitializationSpec::AwaitingOwner(_)
    ));
    let receipt = records.input_receipt();
    assert!(
        receipt.aggregates.is_empty(),
        "a private candidate is not a canonical aggregate pin"
    );
    assert!(matches!(
        receipt.source_members.get(&SourceReadKey::SelectedShape(record.id)),
        Some(SourceRead::SelectedShape(shape)) if Arc::ptr_eq(shape.definition(), &record)
    ));
    let frozen = construction.freeze_selected(&receipt).unwrap();
    frozen.image_records().authenticates(&receipt).unwrap();
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(record.id).unwrap(),
        &record
    ));
    let next = owner.construction_for_image(image).unwrap();
    next.admit_selected_receipts([&receipt]).unwrap();
    assert!(Arc::ptr_eq(
        &next.records().aggregate_record(record.id).unwrap(),
        &record
    ));
    assert!(Arc::ptr_eq(
        &owner.records().aggregate_record(record.id).unwrap(),
        &canonical
    ));
    assert_eq!(canonical.template_fields().unwrap().members().len(), 1);
}

#[test]
fn frozen_composition_admits_its_reflection_records_not_equal_layout_replacements() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let shape = candidate(&owner, &source, scalar, "reflected");
    let id = shape.definition().id;
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert_eq!(construction.records().aggregate_template(id), Some(id));
    construction.admit_selected_member_shape(&shape).unwrap();
    let reflection = construction
        .type_receipt_with_constants(shape.aggregate_type(), [], [])
        .unwrap();
    let selected = construction.input_receipt();
    let image = construction.freeze_selected(&selected).unwrap();
    let data = SemanticDataProjection::from_reflection_records([&reflection], [], []).unwrap();

    let mut replacement = data.receipt().clone();
    let (_, record) = replacement
        .aggregates
        .iter_mut()
        .find(|(aggregate, _)| *aggregate == id)
        .unwrap();
    *record = Arc::new(record.as_ref().clone());
    assert!(matches!(
        image.extend_selected(&owner, &selected, [], [&replacement]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id
    ));
    let (image, selected) = image
        .extend_selected(&owner, &selected, [], [data.receipt()])
        .unwrap();
    let (image, _) = image
        .extend_selected(&owner, &selected, [], [data.receipt()])
        .unwrap();
    assert!(Arc::ptr_eq(
        &image.image_records().aggregate_record(id).unwrap(),
        shape.definition(),
    ));
}

#[test]
fn candidate_admission_refuses_foreign_changed_and_previously_read_shapes() {
    let owner = SemanticStoreOwner::new();
    let (source, scalar) = source_shape(&owner);
    let first = candidate(&owner, &source, scalar, "first");
    let changed = candidate(&owner, &source, scalar, "changed");
    let image = Arc::new(owner.snapshot());
    let late = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let canonical = late
        .records()
        .aggregate_record(source.definition().id)
        .unwrap();
    assert!(
        matches!(late.admit_selected_receipts([&first.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == canonical.id)
    );
    assert!(matches!(late.admit_selected_member_shape(&first),
        Err(SemanticInputError::ChangedAggregate(id)) if id == canonical.id));
    assert!(Arc::ptr_eq(
        &late.records().aggregate_record(canonical.id).unwrap(),
        &canonical
    ));

    let selected = owner.construction_for_image(image).unwrap();
    selected.admit_selected_member_shape(&first).unwrap();
    assert!(matches!(selected.admit_selected_member_shape(&changed),
        Err(SemanticInputError::ChangedAggregate(id)) if id == canonical.id));
    assert!(Arc::ptr_eq(
        &selected.records().aggregate_record(canonical.id).unwrap(),
        first.definition()
    ));

    let foreign = SemanticStoreOwner::new();
    let (foreign_source, foreign_scalar) = source_shape(&foreign);
    let foreign_shape = candidate(&foreign, &foreign_source, foreign_scalar, "foreign");
    assert!(matches!(
        selected.admit_selected_member_shape(&foreign_shape),
        Err(SemanticInputError::DifferentOwner)
    ));
}

#[test]
fn inline_storage_fields_do_not_require_the_nested_lexical_namespace() {
    use crate::{InlineStoragePath, MemberPath, MemberSelectionError, MemberStep};
    let owner = SemanticStoreOwner::new();
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (inner_id, inner_ty) = crate::test_fixtures::struct_record(
        &owner,
        "Formatter",
        vec![("value".into(), crate::default_field(scalar), vec![])],
        false,
    );
    let inner = owner.records().aggregate_record(inner_id).unwrap();
    let mut field = crate::default_field(inner_ty);
    field.exposure = crate::AggregateMemberExposure::AsUsing {
        exclusions: Default::default(),
    };
    let (_, root) = crate::test_fixtures::struct_record(
        &owner,
        "Format_Int",
        vec![("formatter".into(), field, vec![])],
        false,
    );
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.records();
    let path = InlineStoragePath::new(root);
    let selected = path.aggregate(&records).unwrap();
    let (embedding, nested) = selected
        .field_paths()
        .unwrap()
        .next()
        .expect("embedded record");
    assert!(matches!(
        embedding.exposure(),
        crate::AggregateMemberExposure::AsUsing { .. }
    ));
    let nested = nested.unwrap();
    assert_eq!(nested.ty(), inner_ty);
    let selected = nested.aggregate(&records).unwrap();
    assert!(Arc::ptr_eq(&inner, selected.definition()));
    assert!(!selected.definition().source_complete);
    let (field, value) = selected
        .field_paths()
        .unwrap()
        .next()
        .expect("storage field");
    assert!(
        matches!(MemberPath::select_identity(&records, nested.ty(), field.identity(), None),
        Err(MemberSelectionError::PendingSourceNamespace(pending)) if pending.aggregate_id() == inner.id)
    );
    let value = value.unwrap();
    assert_eq!(value.path().steps(), &[
        MemberStep::Member(embedding.identity()),
        MemberStep::Member(field.identity())
    ]);
    assert_eq!(
        records.type_record(value.ty()).as_deref(),
        Some(&crate::Type::Primitive(PrimitiveType::S64))
    );
}

#[test]
fn selected_values_admit_a_nested_nominal_without_member_content() {
    let owner = SemanticStoreOwner::new();
    let (shape, _) = source_shape_named(&owner, "NestedReceipt", 64996);
    let ty = shape.aggregate_type();
    let nominal = owner.records().type_reference(ty).unwrap();
    let pointer = owner.intern_type(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    let receipt = owner.records().selected_values([pointer], []).unwrap();
    assert!(receipt.type_ids().any(|id| id == ty));
    assert!(receipt.aggregates.is_empty());
    assert!(
        receipt
            .nominal_aggregates
            .iter()
            .any(|(id, ..)| *id == shape.definition().id)
    );
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let admitted = construction.admit_selected_values(&receipt).unwrap();
    assert!(admitted.aggregates.is_empty());
    assert_eq!(construction.records().type_reference(ty), Some(nominal));
}

use super::*;
use crate::test_support::complete_empty_member_products;

fn published_layout(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
) -> (TypeId, PublishedSourceMembers) {
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    draft.set_source(crate::AggregateSourceId::new(
        fingerprint,
        jai_base::TextRange::new(0, 80),
    ));
    let ty = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: Vec::new(),
    });
    let number = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
    complete_empty_member_products(draft.definition_mut());
    crate::append_test_field(
        draft.definition_mut(),
        ("value".into(), crate::default_field(number), Vec::new()),
    );
    draft.source_complete = false;
    let id = draft.id();
    draft.publish(owner.records().input_receipt()).unwrap();
    let selected = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(id, &selected).unwrap();
    draft.source_complete = true;
    let mut prepared = owner
        .prepare_closed_source_members(draft, &selected)
        .unwrap_or_else(|refusal| panic!("layout publication: {:?}", refusal.reason));
    let applied = owner
        .admit_source_publication(&mut prepared)
        .unwrap()
        .apply();
    let SourceMemberPublication::ClosedMembers(publication) = applied.publication() else {
        panic!("completed layout publication");
    };
    applied.release();
    (ty, publication)
}

#[test]
fn reopening_a_narrowed_body_preserves_its_issuing_composition() {
    let owner = SemanticStoreOwner::new();
    let (ty, lexical) = published_layout(&owner, "Frame", 64977);
    let (other_ty, other) = published_layout(&owner, "Schema", 64978);
    let id = lexical.aggregate_id();
    let issuer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let grant = |ty, publication: &PublishedSourceMembers| {
        issuer
            .issue_published_execution_representation(
                &owner,
                ExecutionRecordKind::Layout,
                ty,
                publication,
            )
            .unwrap()
    };
    let unrelated = [grant(other_ty, &other)];
    let direct = [grant(ty, &lexical)];
    let inputs = owner.records().selected_values([ty], []).unwrap();
    let writer = owner.edit_source_members(id, &inputs).unwrap();
    let shape = writer.selected_member_shape(ty, &inputs).unwrap();
    drop(writer);
    let shape = owner
        .compose_member_shape(&shape)
        .unwrap()
        .finish([])
        .unwrap();
    let mut composed = shape.definition().as_ref().clone();
    composed.source_complete = true;
    owner
        .publish_composed_members(&shape, Arc::new(composed), || Ok::<_, ()>(()), |_, _| {})
        .unwrap();
    let original = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let physical = original.image_records().aggregate_record(id).unwrap();
    assert!(!Arc::ptr_eq(&physical, lexical.definition()));
    // Only Schema is emitted. Frame's completed layout is retained by the
    // issuer, but is not a record in the emitted body's narrowed stores.
    let selected = original
        .image_records()
        .selected_values([other_ty], [])
        .unwrap();
    let body = original
        .project_emitted_body_data(
            &owner,
            &selected,
            [other_ty],
            [],
            std::collections::BTreeSet::from([other_ty]),
            std::collections::BTreeSet::new(),
        )
        .unwrap();
    assert!(body.stores().aggregates().get(id).is_none());
    let values = body.selected_values_receipt();
    let (reopened, receipt) = body.extend_execution_values(&owner, [&values]).unwrap();
    reopened.authenticates(&receipt).unwrap();
    let projected = reopened
        .project_execution_data(&owner, &receipt, [ty], [], &unrelated)
        .unwrap();
    assert!(Arc::ptr_eq(
        &projected.records().aggregate_record(id).unwrap(),
        &physical
    ));
    assert!(
        matches!(reopened.project_execution_data(&owner, &receipt, [ty], [], &direct),
        Err(ExecutionProjectionError::Input(SemanticInputError::ChangedAggregate(actual))) if actual == id)
    );

    for record in [
        Arc::clone(lexical.definition()),
        Arc::new(physical.as_ref().clone()),
    ] {
        let mut conflicting = values.clone();
        conflicting.aggregates.push((id, record));
        assert!(
            matches!(body.extend_execution_values(&owner, [&conflicting]),
            Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
        );
    }
}

#[test]
fn layout_grant_retains_its_nominal_source_without_unrelated_publications() {
    let owner = SemanticStoreOwner::new();
    let (layout, publication) = published_layout(&owner, "Layout", 64975);
    let (unrelated, unrelated_publication) = published_layout(&owner, "Unrelated", 64976);
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let mut grant = image
        .issue_published_execution_representation(
            &owner,
            ExecutionRecordKind::Layout,
            layout,
            &publication,
        )
        .unwrap();
    let other = image
        .issue_published_execution_representation(
            &owner,
            ExecutionRecordKind::Layout,
            unrelated,
            &unrelated_publication,
        )
        .unwrap();
    // The issuing operation can have read another complete publication.
    let mut selected = grant.selected.clone();
    selected.merge_selected(&other.selected).unwrap();
    grant = image
        .issue_execution_representation(ExecutionRecordKind::Layout, layout, &selected)
        .unwrap();
    let empty = image.image_records().selected_values([], []).unwrap();
    let empty = image.project_value_data(&owner, &empty, [], []).unwrap();
    let consumer = owner
        .construction_for_image(Arc::new(empty.into_stores()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = consumer.image_records().selected_values([], []).unwrap();
    assert!(consumer.image_records().type_record(layout).is_none());
    let projection = consumer
        .project_execution_data(&owner, &selected, [], [], &[grant])
        .unwrap();
    let records = projection.records();
    assert!(records.type_record(layout).is_some());
    assert!(Arc::ptr_eq(
        &records
            .aggregate_record(publication.aggregate_id())
            .unwrap(),
        publication.definition(),
    ));
    assert!(
        records
            .nominal_aggregate_record(unrelated_publication.aggregate_id())
            .is_none()
    );
    assert!(
        records
            .aggregate_record(unrelated_publication.aggregate_id())
            .is_none()
    );
}

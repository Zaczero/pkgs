use super::*;

#[test]
fn aggregate_claim_is_exclusive_storage_authority_and_drop_releases_it() {
    let owner = SemanticStoreOwner::new();
    let draft = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Claimed".into(),
            source_fingerprint: 17,
        })
        .expect("reserve aggregate");
    let id = draft.id();
    let input = owner.records();
    input.aggregate_record(id).expect("read reserved identity");
    let input = input.input_receipt();
    assert!(matches!(
        owner.edit_aggregate(id, &input),
        Err(AggregateWriteError::Busy(busy)) if busy == id
    ));

    drop(draft);
    let records = owner.records();
    records
        .aggregate_record(id)
        .expect("read released aggregate");
    let inputs = records.input_receipt();
    let replacement = owner
        .edit_aggregate(id, &inputs)
        .expect("dropping the storage claim releases the slot");
    drop(replacement);
}

#[test]
fn aggregate_publication_rejects_a_changed_demanded_record() {
    let owner = SemanticStoreOwner::new();
    let dependency = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Dependency".into(),
            source_fingerprint: 21,
        })
        .expect("reserve dependency");
    let dependency_id = dependency.id();
    let mut dependency = dependency;
    dependency.definition_mut().notes = vec!["first version".into()];
    dependency
        .publish(owner.records().input_receipt())
        .expect("publish initial dependency");

    let records = owner.records();
    records
        .aggregate_record(dependency_id)
        .expect("read dependency");
    let stale_inputs = records.input_receipt();
    let mut result = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Result".into(),
            source_fingerprint: 22,
        })
        .expect("reserve result");
    result.definition_mut().notes = vec!["computed from first version".into()];
    let prepared = result.prepare(stale_inputs).expect("prepare result");

    let current = owner.records();
    current.aggregate_record(dependency_id);
    let current_inputs = current.input_receipt();
    let mut dependency = owner
        .edit_aggregate(dependency_id, &current_inputs)
        .expect("claim dependency");
    dependency.definition_mut().notes = vec!["second version".into()];
    dependency
        .publish(current_inputs)
        .expect("publish changed dependency");

    let refusal = AggregateWriteBatch::new(vec![prepared])
        .expect("single publication batch")
        .publish()
        .unwrap_err();
    assert_eq!(refusal.reason, AggregateWriteError::Changed(dependency_id));
    assert_eq!(refusal.input.publications[0].definition.notes, vec![
        "computed from first version".to_owned()
    ],);
    drop(refusal);
    assert_eq!(
        owner
            .records()
            .aggregate_record(dependency_id)
            .expect("current dependency")
            .notes,
        vec!["second version".to_owned()]
    );
}

#[test]
fn aggregate_batch_authenticates_all_inputs_before_any_slot_changes() {
    let owner = SemanticStoreOwner::new();
    let seed = |name: &str, fingerprint| {
        let mut draft = owner
            .reserve_aggregate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: name.into(),
                source_fingerprint: fingerprint,
            })
            .expect("reserve aggregate");
        let id = draft.id();
        draft.definition_mut().notes = vec![format!("{name} before")];
        draft
            .publish(owner.records().input_receipt())
            .expect("publish aggregate");
        id
    };
    let first = seed("First", 31);
    let second = seed("Second", 32);
    let dependency = seed("Dependency", 33);

    let inputs = owner.records();
    for id in [first, second, dependency] {
        inputs.aggregate_record(id).expect("pin batch input");
    }
    let inputs = inputs.input_receipt();
    let mut first_draft = owner
        .edit_aggregate(first, &inputs)
        .expect("claim first target");
    first_draft.definition_mut().notes = vec!["First after".into()];
    let first_prepared = first_draft
        .prepare(inputs.clone())
        .expect("prepare first target");
    let mut second_draft = owner
        .edit_aggregate(second, &inputs)
        .expect("claim second target");
    second_draft.definition_mut().notes = vec!["Second after".into()];
    let second_prepared = second_draft
        .prepare(inputs.clone())
        .expect("prepare second target");
    let batch = AggregateWriteBatch::new(vec![first_prepared, second_prepared])
        .expect("prepare two-target batch");

    let dependency_input = owner.records();
    dependency_input
        .aggregate_record(dependency)
        .expect("read peer dependency");
    let dependency_receipt = dependency_input.input_receipt();
    let mut peer = owner
        .edit_aggregate(dependency, &dependency_receipt)
        .expect("claim peer dependency");
    peer.definition_mut().notes = vec!["Dependency changed".into()];
    peer.publish(dependency_receipt)
        .expect("publish dependency update");
    let scalar = owner.intern_constant(ConstantValue::Integer(BigInt::from(73)));

    let refusal = batch.publish().unwrap_err();
    assert_eq!(refusal.reason, AggregateWriteError::Changed(dependency));
    assert_eq!(
        refusal
            .input
            .publications
            .iter()
            .map(|publication| publication.definition.notes[0].as_str())
            .collect::<Vec<_>>(),
        ["First after", "Second after"],
    );
    drop(refusal);
    for (id, expected) in [(first, "First before"), (second, "Second before")] {
        assert_eq!(owner.records().aggregate_record(id).unwrap().notes, vec![
            expected.to_owned()
        ]);
    }
    assert_eq!(
        owner.records().constant_record(scalar).as_deref(),
        Some(&ConstantValue::Integer(BigInt::from(73)))
    );
}

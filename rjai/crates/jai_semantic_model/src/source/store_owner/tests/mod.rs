use std::collections::BTreeSet;

use num_bigint::BigInt;

use super::*;
use crate::{ConstantValue, PrimitiveType};

mod aggregate_context;
mod instance_completion;

fn allocate_code_node_record(
    owner: &SemanticStoreOwner,
    source_fingerprint: u64,
    code_node_base: bool,
) -> AggregateId {
    let id = owner.allocate_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Code_Node".into(),
        source_fingerprint,
    });
    owner
        .aggregates_mut()
        .get_mut(id)
        .expect("new aggregate is a source definition")
        .code_node_base = code_node_base;
    id
}

fn replace_code_node_flag(owner: &SemanticStoreOwner, id: AggregateId, value: bool) {
    let records = owner.records();
    records
        .aggregate_record(id)
        .expect("read current definition");
    let receipt = records.input_receipt();
    let mut replacement = owner
        .edit_aggregate(id, &receipt)
        .expect("claim current definition");
    replacement.definition_mut().code_node_base = value;
    replacement.publish(receipt).expect("publish flag change");
}

fn replace_aggregate_notes(owner: &SemanticStoreOwner, id: AggregateId) {
    let records = owner.records();
    records
        .aggregate_record(id)
        .expect("read current definition");
    let receipt = records.input_receipt();
    let mut replacement = owner
        .edit_aggregate(id, &receipt)
        .expect("claim current definition");
    replacement
        .definition_mut()
        .notes
        .push("replacement".into());
    replacement
        .publish(receipt)
        .expect("publish aggregate replacement");
}

#[test]
fn fresh_scope_on_the_same_image_rejects_replaced_constant_allocation() {
    let owner = SemanticStoreOwner::new();
    let image = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let value = ConstantValue::Integer(391434.into());
    let id = construction.intern_constant(value.clone());
    let first = construction.record_scope().unwrap();
    let original = first.constant_record(id).unwrap();
    let elected = first.input_receipt();
    assert!(construction.authenticates(&elected).is_ok());
    // Fault at the backing owner: change only the allocation, not the source
    // image, semantic owner, ID, or value. A stale reader still has its pin.
    let SemanticConstructionBacking::Image {
        helper_constants, ..
    } = &construction.backing
    else {
        unreachable!()
    };
    helper_constants
        .lock()
        .unwrap()
        .extend_changed([(id, Arc::new(value))]);
    let fresh = construction.record_scope().unwrap();
    let replaced = fresh.constant_record(id).unwrap();
    assert_eq!(*original, *replaced);
    assert!(!Arc::ptr_eq(&original, &replaced));
    assert!(!elected.same_inputs(&fresh.input_receipt()));
    assert_eq!(
        construction.authenticates(&elected),
        Err(SemanticInputError::ChangedConstant(id))
    );
}

#[test]
fn selected_input_receipts_merge_sorted_pins_and_keep_conflicts_strict() {
    let owner = SemanticStoreOwner::new();
    let mut types = [
        owner.intern_type(Type::Primitive(PrimitiveType::S8)),
        owner.intern_type(Type::Primitive(PrimitiveType::S16)),
        owner.intern_type(Type::Primitive(PrimitiveType::S32)),
    ];
    let mut constants = [
        owner.intern_constant(ConstantValue::Integer(BigInt::from(0))),
        owner.intern_constant(ConstantValue::Integer(BigInt::from(1))),
        owner.intern_constant(ConstantValue::Integer(BigInt::from(2))),
    ];
    types.sort();
    constants.sort();

    let first_records = owner.records();
    for index in [0, 2] {
        assert!(first_records.type_record(types[index]).is_some());
        assert!(first_records.constant_record(constants[index]).is_some());
    }
    let mut merged = first_records.input_receipt();

    let later_records = owner.records();
    for index in [1, 2] {
        assert!(later_records.type_record(types[index]).is_some());
        assert!(later_records.constant_record(constants[index]).is_some());
    }
    merged
        .merge_selected(&later_records.input_receipt())
        .expect("same-owner records merge");
    assert_eq!(
        merged.types.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        types
    );
    assert_eq!(
        merged
            .constants
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        constants
    );

    let unchanged = merged.clone();
    assert!(merged.retains_inputs(&first_records.input_receipt()));
    assert!(!first_records.input_receipt().retains_inputs(&merged));
    merged
        .merge_selected(&unchanged)
        .expect("unchanged records are a no-op merge");
    assert!(merged.same_inputs(&unchanged));

    let conflicting = SemanticInputReceipt {
        owner: owner.owner_id(),
        image_revision: None,
        types: vec![(types[1], Arc::new(Type::Primitive(PrimitiveType::S16)))],
        constants: Vec::new(),
        aggregates: Vec::new(),
        source_members: SourceReads::default(),
        nominal_aggregates: Vec::new(),
    };
    assert!(matches!(
        merged.merge_selected(&conflicting),
        Err(SemanticInputError::ChangedType(id)) if id == types[1]
    ));
    assert!(!merged.retains_inputs(&conflicting));
    assert!(merged.same_inputs(&unchanged));
}

#[test]
fn selected_pin_merge_handles_sparse_and_interleaved_ids() {
    let two = Arc::new("two");
    let four = Arc::new("four");
    let eight = Arc::new("eight");
    let current = [
        (TypeId(2), Arc::clone(&two)),
        (TypeId(4), Arc::clone(&four)),
        (TypeId(8), Arc::clone(&eight)),
    ];
    let incoming = [
        (TypeId(1), Arc::new("one")),
        (TypeId(2), two),
        (TypeId(3), Arc::new("three")),
        (TypeId(4), four),
        (TypeId(8), eight),
        (TypeId(9), Arc::new("nine")),
    ];
    let additions = prepare_record_pins(&current, &incoming, SemanticInputError::ChangedType)
        .expect("matching pins and new IDs merge");
    assert_eq!(additions.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [
        TypeId(1),
        TypeId(3),
        TypeId(9)
    ]);
    let conflicting = [(TypeId(1), Arc::new("one")), (TypeId(4), Arc::new("four"))];
    assert!(matches!(
        prepare_record_pins(&current, &conflicting, SemanticInputError::ChangedType),
        Err(SemanticInputError::ChangedType(TypeId(4)))
    ));
}

#[test]
fn preparing_one_pin_does_not_rescan_accumulated_pin_order() {
    let current: Vec<_> = (0..4096).map(|id| id * 2).collect();
    let calls = std::cell::Cell::new(0);
    let additions = prepare_sorted_pins(
        &current,
        &[4097],
        |id| {
            calls.set(calls.get() + 1);
            *id
        },
        |_, _| panic!("the incoming ID is absent"),
    )
    .unwrap();
    assert_eq!(additions, [4097]);
    assert!(
        (1..=32).contains(&calls.get()),
        "{} key evaluations",
        calls.get()
    );
}

#[test]
fn construction_record_views_share_exact_aggregate_pins() {
    let owner = SemanticStoreOwner::new();
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Pinned".into(),
            source_fingerprint: 17,
        })
        .unwrap();
    let id = initial.id();
    initial.definition_mut().source_complete = true;
    initial
        .publish(owner.records().input_receipt())
        .expect("publish aggregate");

    let construction = owner.construction();
    let from_construction = construction.aggregate_record(id).unwrap();
    let records = construction.records();
    let from_records = records.aggregate_record(id).unwrap();
    let receipt = construction.input_receipt();

    assert_eq!(construction.owner_id(), owner.owner_id());
    assert_eq!(records.owner_id(), owner.owner_id());
    assert_eq!(receipt.owner_id(), owner.owner_id());
    assert!(Arc::ptr_eq(&from_construction, &from_records));
    assert!(receipt.same_inputs(&records.input_receipt()));

    let read = owner.read();
    assert_eq!(read.authenticates(&receipt), Ok(()));
    drop(read);
    let write = owner.write();
    assert_eq!(write.authenticates(&receipt), Ok(()));
    drop(write);

    let mut changed = from_construction.as_ref().clone();
    changed.notes.push("new revision".into());
    owner.aggregates_mut().restore(id, Arc::new(changed));

    let current = owner.records();
    current.aggregate_record(id).unwrap();
    assert!(
        matches!(receipt.clone().merge(current.input_receipt()), Err(SemanticInputError::ChangedAggregate(changed)) if changed == id)
    );
    assert!(
        receipt
            .clone()
            .merge(records.input_receipt())
            .unwrap()
            .same_inputs(&receipt)
    );

    let through_construction = construction.aggregate_record(id).unwrap();
    let through_records = records.aggregate_record(id).unwrap();
    assert!(Arc::ptr_eq(&from_construction, &through_construction));
    assert!(Arc::ptr_eq(&from_records, &through_records));
    assert_eq!(
        owner.authenticates(&receipt),
        Err(SemanticInputError::ChangedAggregate(id))
    );
    let read = owner.read();
    assert_eq!(
        read.authenticates(&receipt),
        Err(SemanticInputError::ChangedAggregate(id))
    );
    drop(read);
    let write = owner.write();
    assert_eq!(
        write.authenticates(&receipt),
        Err(SemanticInputError::ChangedAggregate(id))
    );
}

#[test]
fn live_record_views_collect_procedure_references_from_nested_constants() {
    let owner = SemanticStoreOwner::new();
    let value_type = owner
        .types_mut()
        .intern(Type::Primitive(PrimitiveType::S32));
    let aggregate = owner.aggregates_mut().declare(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "ProcedureReferences".into(),
        source_fingerprint: 19,
    });
    let aggregate_type = owner.types_mut().intern(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    let callable = |slot| crate::ExecutableCallableIdentity {
        origin: crate::ExecutableCallableOrigin::Declaration {
            provider: crate::ExecutableProviderDeclaration {
                source: crate::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(31),
                        instance: jai_base::UnitInstanceFingerprint([slot; 32]),
                    }),
                    revision: jai_base::SourceRevision(1),
                },
                declaration_slot: u32::from(slot),
                declaration_fingerprint: [slot; 32],
            },
            body_slot: u32::from(slot),
            body_fingerprint: [slot; 32],
        },
        specialization: None,
    };
    let procedure_callable = callable(1);
    let address_callable = callable(2);
    let root = {
        let mut constants = owner.constants_mut();
        let procedure = constants.intern(ConstantValue::Procedure {
            symbol: "callback$record".into(),
            ty: value_type,
            callable: procedure_callable.clone(),
        });
        let address = constants.intern(ConstantValue::ProcedureAddress {
            symbol: "function$record".into(),
            ty: value_type,
            callable: address_callable.clone(),
            callable_signature: None,
        });
        constants.intern(ConstantValue::Aggregate {
            ty: aggregate_type,
            fields: vec![
                (Some("callback".into()), procedure),
                (Some("address".into()), address),
            ],
        })
    };

    let references = owner.records().procedure_references([root]);
    assert_eq!(references.iter().cloned().collect::<Vec<_>>(), vec![
        crate::ProcedureConstantReference::Procedure(procedure_callable),
        crate::ProcedureConstantReference::Address(address_callable),
    ]);
}

#[test]
fn source_revision_lookup_uses_the_record_already_pinned_by_its_view() {
    let owner = SemanticStoreOwner::new();
    let source = crate::AggregateSourceId::new(31, jai_base::TextRange::new(2, 19));
    let old_body = [73; 32];
    let new_body = [19; 32];
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Revision".into(),
            source_fingerprint: source.fingerprint,
        })
        .unwrap();
    let id = initial.id();
    initial.set_source(source);
    initial.definition_mut().source_complete = true;
    initial.definition_mut().source_body_fingerprint = old_body;
    initial
        .publish(owner.records().input_receipt())
        .expect("publish old source body");

    let old_view = owner.records();
    let old_record = old_view.aggregate_record(id).expect("pin old body");
    let old_receipt = old_view.input_receipt();
    // Simulate a replaced revision independently of normal publication, which
    // refuses changes to a completed source record.
    let mut replacement = old_record.as_ref().clone();
    replacement.source_body_fingerprint = new_body;
    owner.aggregates_mut().restore(id, Arc::new(replacement));

    assert_eq!(
        old_view.find_source_aggregate_revision(source, new_body),
        None,
        "a view pinned to the old body cannot accept the new body revision"
    );
    assert_eq!(
        old_view.find_source_aggregate_revision(source, old_body),
        Some(id),
        "the old body remains available within the operation that pinned it"
    );
    assert!(Arc::ptr_eq(
        &old_record,
        &old_view.aggregate_record(id).expect("read pinned body")
    ));
    assert!(old_receipt.same_inputs(&old_view.input_receipt()));
    assert_eq!(
        owner.authenticates(&old_view.input_receipt()),
        Err(SemanticInputError::ChangedAggregate(id)),
        "the operation receipt must retain the exact record it consumed"
    );

    let new_view = owner.records();
    let new_record = new_view.aggregate_record(id).expect("read new body");
    assert_eq!(
        new_view.find_source_aggregate_revision(source, new_body),
        Some(id)
    );
    assert_eq!(new_record.source_body_fingerprint, new_body);
    assert!(!Arc::ptr_eq(&old_record, &new_record));
    assert_eq!(owner.authenticates(&new_view.input_receipt()), Ok(()));
}

#[test]
fn source_revision_lookup_rejects_a_reassigned_source_identity_from_an_old_pin() {
    let owner = SemanticStoreOwner::new();
    let source_a = crate::AggregateSourceId::new(37, jai_base::TextRange::new(4, 23));
    let source_b = crate::AggregateSourceId::new(41, jai_base::TextRange::new(4, 23));
    let body = [113; 32];
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Reassigned".into(),
            source_fingerprint: source_a.fingerprint,
        })
        .unwrap();
    let id = initial.id();
    initial.set_source(source_a);
    initial.definition_mut().source_complete = true;
    initial.definition_mut().source_body_fingerprint = body;
    initial
        .publish(owner.records().input_receipt())
        .expect("publish first source identity");

    let old_view = owner.records();
    let old_record = old_view.aggregate_record(id).expect("pin source A");
    let mut replacement = old_record.as_ref().clone();
    replacement.source = Some(source_b);
    owner.aggregates_mut().restore(id, Arc::new(replacement));

    assert_eq!(
        owner.read().aggregates.find_source(source_b),
        Some(id),
        "the live source index now assigns the slot to B"
    );
    assert_eq!(
        old_view.find_source_aggregate_revision(source_b, body),
        None,
        "the pinned A record cannot answer a lookup for B"
    );
    assert_eq!(
        old_view.aggregate_record(id).unwrap().source,
        Some(source_a)
    );
    assert!(Arc::ptr_eq(
        &old_record,
        &old_view.aggregate_record(id).unwrap()
    ));

    let current = owner.records();
    let current_record = current.aggregate_record(id).unwrap();
    assert_eq!(
        current.find_source_aggregate_revision(source_b, body),
        Some(id)
    );
    assert_eq!(current_record.source, Some(source_b));
    assert!(!Arc::ptr_eq(&old_record, &current_record));
}

fn ordered_pin_publications(
    id: AggregateId,
    first: Arc<AggregateDef>,
    second: Arc<AggregateDef>,
) -> (Arc<AggregateDef>, Arc<AggregateDef>, Arc<AggregateDef>) {
    use std::sync::mpsc;

    let pins = Arc::new(Mutex::new(AggregateReadPins::default()));
    let (first_start, first_wait) = mpsc::channel();
    let (second_start, second_wait) = mpsc::channel();
    let (published, results) = mpsc::channel();
    let (first_result, second_result) = std::thread::scope(|scope| {
        let first_pins = Arc::clone(&pins);
        let first_published = published.clone();
        scope.spawn(move || {
            first_wait.recv().expect("first publication signal");
            first_published
                .send(('a', pin_aggregate_record(&first_pins, id, first)))
                .expect("send first pin result");
        });

        let second_pins = Arc::clone(&pins);
        scope.spawn(move || {
            second_wait.recv().expect("second publication signal");
            published
                .send(('b', pin_aggregate_record(&second_pins, id, second)))
                .expect("send second pin result");
        });

        first_start.send(()).expect("start first publication");
        let (first_name, first_result) = results.recv().expect("first publication completes");
        assert_eq!(first_name, 'a');
        second_start.send(()).expect("start second publication");
        let (second_name, second_result) = results.recv().expect("second publication completes");
        assert_eq!(second_name, 'b');
        (first_result, second_result)
    });
    let stored = pins
        .lock()
        .expect("semantic record pins were poisoned")
        .get(&id)
        .cloned()
        .expect("a publication installed a pin");
    (first_result, second_result, stored)
}

#[test]
fn concurrent_pin_publication_returns_the_first_winner_in_both_orders() {
    let owner = SemanticStoreOwner::new();
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "ConcurrentPins".into(),
            source_fingerprint: 43,
        })
        .unwrap();
    let id = initial.id();
    initial.definition_mut().source_complete = true;
    initial.definition_mut().notes = vec!["old candidate".into()];
    initial
        .publish(owner.records().input_receipt())
        .expect("publish first pin candidate");
    let old_view = owner.records();
    let old = old_view.aggregate_record(id).unwrap();
    let mut replacement = old.as_ref().clone();
    replacement.notes = vec!["new candidate".into()];
    owner.aggregates_mut().restore(id, Arc::new(replacement));
    let new = owner.records().aggregate_record(id).unwrap();
    assert!(!Arc::ptr_eq(&old, &new));

    for (first, second) in [
        (Arc::clone(&old), Arc::clone(&new)),
        (Arc::clone(&new), Arc::clone(&old)),
    ] {
        let expected = Arc::clone(&first);
        let (first_result, second_result, stored) = ordered_pin_publications(id, first, second);
        assert!(Arc::ptr_eq(&expected, &first_result));
        assert!(Arc::ptr_eq(&expected, &second_result));
        assert!(Arc::ptr_eq(&expected, &stored));
    }
}

#[test]
fn code_node_base_record_selects_first_flagged_unindexed_record_and_pins_only_it() {
    let owner = SemanticStoreOwner::new();
    let key = AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Code_Node".into(),
        source_fingerprint: 0,
    };
    let canonical = owner.declare_aggregate(key.clone());
    owner
        .aggregates_mut()
        .get_mut(canonical)
        .expect("canonical source definition")
        .code_node_base = false;
    let first_flagged = allocate_code_node_record(&owner, 0, true);
    let second_flagged = allocate_code_node_record(&owner, 1, true);
    let unrelated = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Unrelated".into(),
            source_fingerprint: 2,
        })
        .expect("reserve unrelated aggregate");
    let unrelated_id = unrelated.id();
    unrelated
        .publish(owner.records().input_receipt())
        .expect("publish unrelated aggregate");

    let construction = owner.construction();
    let first_view = construction.records();
    let second_view = construction.records();
    let selected = first_view
        .code_node_base_record()
        .expect("first flagged record");
    let shared_selected = second_view
        .code_node_base_record()
        .expect("shared operation pin");
    let finalized = second_view
        .finalized_code_node_base_record()
        .expect("source definition has no instance state");
    let receipt = first_view.input_receipt();

    assert_eq!(
        first_view.find_canonical_aggregate(crate::AggregateKind::Struct, "Code_Node"),
        Some(canonical),
        "the flagged source-identity record is not the canonical index entry"
    );
    assert_eq!(selected.id, first_flagged);
    assert_eq!(shared_selected.id, first_flagged);
    assert_eq!(finalized.id, first_flagged);
    assert!(
        !finalized.source_complete,
        "source completion is not the instance-finalization facet"
    );
    assert_ne!(first_flagged, second_flagged);
    assert!(Arc::ptr_eq(&selected, &shared_selected));
    assert!(Arc::ptr_eq(&selected, &finalized));
    assert_eq!(
        receipt
            .aggregates
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        vec![first_flagged],
        "a selected-record lookup pins only its winner"
    );
    assert_eq!(owner.authenticates(&receipt), Ok(()));

    replace_aggregate_notes(&owner, unrelated_id);
    assert_eq!(
        owner.authenticates(&receipt),
        Ok(()),
        "a replacement to an unselected aggregate does not widen the receipt"
    );
    drop(construction);
    let null_type = owner.intern_type(Type::Null);
    assert_eq!(owner.records().find_type(&Type::Null), Some(null_type));
}

#[test]
fn code_node_base_lookup_miss_does_not_pin_and_bulk_enumeration_still_does() {
    let owner = SemanticStoreOwner::new();
    let first = allocate_code_node_record(&owner, 3, false);
    let second = allocate_code_node_record(&owner, 4, false);

    let no_match = owner.records();
    assert!(no_match.code_node_base_record().is_none());
    assert!(no_match.finalized_code_node_base_record().is_none());
    assert!(
        no_match.input_receipt().aggregates.is_empty(),
        "nonmatching records are not part of the receipt"
    );

    let bulk = owner.records();
    let records = bulk.aggregate_records();
    assert_eq!(
        records.iter().map(|record| record.id).collect::<Vec<_>>(),
        vec![first, second]
    );
    assert_eq!(
        bulk.input_receipt()
            .aggregates
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        vec![first, second],
        "bulk enumeration still pins all returned definitions"
    );
}

#[test]
fn code_node_base_selector_respects_a_prior_unflagged_pin() {
    let owner = SemanticStoreOwner::new();
    let id = allocate_code_node_record(&owner, 5, false);
    let construction = owner.construction();
    let first_view = construction.records();
    let old = first_view
        .aggregate_record(id)
        .expect("pin old unflagged record");
    let receipt = first_view.input_receipt();

    replace_code_node_flag(&owner, id, true);
    let next_view = construction.records();
    assert!(
        next_view.code_node_base_record().is_none(),
        "the old unflagged pin wins over a new flagged backing revision"
    );
    assert!(Arc::ptr_eq(&old, &next_view.aggregate_record(id).unwrap()));
    assert_eq!(
        owner.authenticates(&receipt),
        Err(SemanticInputError::ChangedAggregate(id))
    );
    drop(construction);
}

#[test]
fn code_node_base_selector_retains_a_prior_flagged_pin_after_removal() {
    let owner = SemanticStoreOwner::new();
    let id = allocate_code_node_record(&owner, 6, true);
    let construction = owner.construction();
    let first_view = construction.records();
    let old = first_view
        .finalized_code_node_base_record()
        .expect("pin old flagged record");
    let receipt = first_view.input_receipt();

    replace_code_node_flag(&owner, id, false);
    let next_view = construction.records();
    let selected = next_view
        .finalized_code_node_base_record()
        .expect("the operation keeps its pinned old decision");
    assert_eq!(selected.id, id);
    assert!(selected.code_node_base);
    assert!(Arc::ptr_eq(&old, &selected));
    assert_eq!(
        owner.authenticates(&receipt),
        Err(SemanticInputError::ChangedAggregate(id))
    );
    drop(construction);
}

#[test]
fn code_node_selector_wins_over_a_delayed_backing_candidate() {
    use std::sync::mpsc;

    let owner = SemanticStoreOwner::new();
    let id = allocate_code_node_record(&owner, 7, false);
    let stale_candidate = {
        let read = owner.read();
        Arc::clone(read.aggregates.get(id).expect("initial backing record"))
    };
    replace_code_node_flag(&owner, id, true);

    let construction = owner.construction();
    let records = construction.records();
    let pins = Arc::clone(&records.aggregates);
    let (candidate_ready, candidate_ready_rx) = mpsc::channel();
    let (publish_stale, publish_stale_rx) = mpsc::channel();
    let (published, published_rx) = mpsc::channel();
    let selected = std::thread::scope(|scope| {
        let getter = scope.spawn(move || {
            candidate_ready
                .send(())
                .expect("report cloned backing candidate");
            publish_stale_rx
                .recv()
                .expect("wait until selector publishes");
            published
                .send(pin_aggregate_record(&pins, id, stale_candidate))
                .expect("report pin winner");
        });
        candidate_ready_rx
            .recv()
            .expect("backing candidate was cloned before selection");

        let selected = records
            .code_node_base_record()
            .expect("new flagged backing record");
        assert!(selected.code_node_base);
        publish_stale.send(()).expect("allow delayed publication");
        let delayed_winner = published_rx.recv().expect("delayed getter completes");
        assert!(
            Arc::ptr_eq(&selected, &delayed_winner),
            "late publication returns the selected operation's shared pin"
        );
        getter.join().expect("delayed getter completes");
        selected
    });
    assert_eq!(selected.id, id);
    assert_eq!(
        records.input_receipt().aggregates.len(),
        1,
        "the selected record is the only pin in this operation"
    );
    drop(construction);
}

#[test]
fn code_node_base_records_support_every_backing_without_live_reentry() {
    let owner = SemanticStoreOwner::new();
    let id = allocate_code_node_record(&owner, 8, true);
    let image = Arc::new(owner.snapshot());
    let image_records = image.records();
    let builder = image.builder();
    let builder_records = builder.records();
    let construction = owner
        .construction_for_image(Arc::clone(&image))
        .expect("construct against this owner's image");
    let construction_selected = construction
        .records()
        .code_node_base_record()
        .expect("construction image selection");

    let writer = owner.write();
    let image_selected = image_records
        .code_node_base_record()
        .expect("immutable image selection");
    let builder_selected = builder_records
        .code_node_base_record()
        .expect("builder selection");
    let construction_selected_again = construction
        .records()
        .code_node_base_record()
        .expect("construction image selection while the live owner is held");
    assert_eq!(
        [
            image_selected.id,
            builder_selected.id,
            construction_selected.id,
            construction_selected_again.id,
        ],
        [id; 4]
    );
    drop(writer);

    let sealed = construction.seal().expect("seal construction image");
    let sealed_records = sealed.image_records();
    let writer = owner.write();
    let sealed_selected = sealed_records
        .code_node_base_record()
        .expect("sealed image selection while the live owner is held");
    assert_eq!(sealed_selected.id, id);
    drop(writer);
}

#[test]
fn image_construction_keeps_its_source_and_helper_records() {
    let owner = SemanticStoreOwner::new();
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Captured".into(),
            source_fingerprint: 23,
        })
        .unwrap();
    let id = initial.id();
    initial.definition_mut().notes.push("captured".into());
    crate::test_support::complete_empty_member_products(initial.definition_mut());
    initial
        .publish(owner.records().input_receipt())
        .expect("publish initial aggregate");

    let source = Arc::new(owner.snapshot());
    let source_aggregate = source.aggregates().get(id).unwrap().clone();
    let source_revision = source.revision();
    let live_records = owner.records();
    live_records.aggregate_record(id).unwrap();
    let live_receipt = live_records.input_receipt();
    let mut replacement = owner.edit_aggregate(id, &live_receipt).unwrap();
    replacement
        .definition_mut()
        .notes
        .push("live replacement".into());
    replacement
        .publish(live_receipt)
        .expect("publish newer aggregate");

    let mut construction = owner
        .construction_for_image(Arc::clone(&source))
        .expect("same owner can construct from its image");
    let writer = owner.write();
    let captured = construction.aggregate_record(id).unwrap();
    assert!(Arc::ptr_eq(&captured, &source_aggregate));
    assert_eq!(captured.notes, vec!["captured".to_owned()]);
    drop(writer);

    let helper_type = construction.intern_type(Type::Primitive(PrimitiveType::U8));
    let helper_type_record = construction.type_record(helper_type).unwrap();
    let helper_constant = construction.intern_constant(ConstantValue::Integer(BigInt::from(41)));
    let helper_constant_record = construction.constant_record(helper_constant).unwrap();
    let construction_records = construction.records();
    assert!(Arc::ptr_eq(
        &helper_type_record,
        &construction_records.type_record(helper_type).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &helper_constant_record,
        &construction_records
            .constant_record(helper_constant)
            .unwrap()
    ));
    assert!(Arc::ptr_eq(
        &captured,
        &construction_records.aggregate_record(id).unwrap()
    ));
    let receipt = construction.input_receipt();
    assert!(receipt.image_revision.is_some());
    assert_eq!(construction.authenticates(&receipt), Ok(()));
    assert!(receipt.same_inputs(&construction_records.input_receipt()));
    assert_eq!(
        owner.edit_aggregate(id, &receipt).err(),
        Some(AggregateWriteError::ImageBackedInput)
    );
    assert_eq!(
        construction.declare_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Forbidden".into(),
            source_fingerprint: 0,
        }),
        Err(AggregateWriteError::AggregateWritesUnavailable)
    );

    let sealed = construction.seal().expect("seal image construction");
    assert_eq!(sealed.owner_id(), owner.owner_id());
    assert!(std::ptr::eq(sealed.source_image(), source.as_ref()));
    let sealed_records = sealed.image_records();
    assert!(Arc::ptr_eq(
        &helper_type_record,
        &sealed_records.type_record(helper_type).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &helper_constant_record,
        &sealed_records.constant_record(helper_constant).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &source_aggregate,
        &sealed_records.aggregate_record(id).unwrap()
    ));
    assert_eq!(sealed.source_image().revision(), source_revision);
    assert_eq!(sealed.authenticates(&receipt), Ok(()));

    let same_universe_other_owner = SemanticStoreOwner::with_universe(owner.universe_id());
    assert!(matches!(
        same_universe_other_owner.construction_for_image(source),
        Err(SemanticInputError::DifferentOwner)
    ));
}

pub(crate) fn reserve_nominal_fixture(
    owner: &SemanticStoreOwner,
    name: &str,
) -> Box<crate::AggregateInstanceReservation> {
    reserve_nominal_fixture_with_source(
        owner,
        name,
        crate::AggregateSourceId::new(83, jai_base::TextRange::new(0, 8)),
    )
}

fn reserve_nominal_fixture_with_source(
    owner: &SemanticStoreOwner,
    name: &str,
    source: crate::AggregateSourceId,
) -> Box<crate::AggregateInstanceReservation> {
    let base = owner.declare_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: 83,
    });
    {
        let mut aggregates = owner.aggregates_mut();
        aggregates.set_source(base, source).unwrap();
        let definition = aggregates.get_mut(base).expect("template");
        definition.set_template_fields(crate::MemberProductBuilder::new().finish());
        definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
        definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
            crate::MemberProductBuilder::new().finish(),
        );
        definition.parameters.push(crate::GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        });
    }
    let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
    let arguments = [crate::AggregateArgument::Type(scalar)];
    let substitution = {
        let stores = owner.read();
        stores
            .aggregates
            .substitution_from_arguments(base, &arguments, &stores.types)
            .expect("exact instance substitution")
    };
    let context = crate::AggregateConstructionContext::context_free(substitution);
    let mut state = owner.write();
    let issuer = state.owner_id();
    let state = state.fixture_stores_mut();
    match state
        .aggregates
        .reserve_instance_with_context(
            issuer,
            base,
            &arguments,
            context,
            &state.types,
            &state.constants,
        )
        .expect("reserve nominal")
    {
        crate::AggregateNominalRequest::Reserved(reservation) => reservation,
        _ => panic!("first request must own the reservation"),
    }
}

#[test]
fn nominal_extension_survives_unrelated_append_without_admitting_content() {
    let owner = SemanticStoreOwner::new();
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(image).expect("bound input");
    let reservation = reserve_nominal_fixture(&owner, "A");
    let id = reservation.id();
    assert!(
        !construction
            .records()
            .aggregate_shell_matches(id, reservation.shell())
    );
    owner.declare_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "B".into(),
        source_fingerprint: 89,
    });
    construction
        .admit_nominal(&reservation.receipt())
        .expect("owner-issued extension");
    let resumed = construction.fork_for_image().expect("same retained input");
    assert!(
        resumed
            .records()
            .aggregate_shell_matches(id, reservation.shell())
    );
    assert!(resumed.records().aggregate_identity(id).is_some());
    assert!(
        resumed.records().aggregate_record(id).is_none(),
        "nominal admission cannot claim a completed header or member definition"
    );
    let receipt = resumed.records().input_receipt();
    resumed
        .authenticates(&receipt)
        .expect("unrelated append is not a refusal");
}

#[test]
fn nominal_extension_refuses_another_owner_reservation() {
    let owner = SemanticStoreOwner::new();
    let other = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .expect("bound input");
    let reservation = reserve_nominal_fixture(&other, "Foreign");
    assert_eq!(
        construction.admit_nominal(&reservation.receipt()),
        Err(SemanticInputError::NominalIssuerMismatch)
    );
    assert!(
        construction
            .records()
            .aggregate_identity(reservation.id())
            .is_none()
    );
}

#[test]
fn nominal_extension_refuses_identical_instance_from_another_owner() {
    let owner = SemanticStoreOwner::new();
    let other = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .expect("bound input");
    let source = crate::AggregateSourceId::new(83, jai_base::TextRange::new(0, 8));
    let local = reserve_nominal_fixture_with_source(&owner, "Same", source);
    let foreign = reserve_nominal_fixture_with_source(&other, "Same", source);
    assert_ne!(owner.owner_id(), other.owner_id());
    assert_eq!(local.id(), foreign.id());
    assert_eq!(local.key(), foreign.key());
    assert!(
        !Arc::ptr_eq(local.shell(), foreign.shell()),
        "the two shells have distinct canonical owners"
    );
    assert_eq!(
        construction.admit_nominal(&foreign.receipt()),
        Err(SemanticInputError::NominalIssuerMismatch),
        "matching persistent identity is not proof of the issuing store"
    );
    assert!(
        construction
            .records()
            .aggregate_identity(local.id())
            .is_none()
    );
    construction
        .admit_nominal(&local.receipt())
        .expect("the actual owner's receipt remains admissible");
    assert!(
        construction
            .records()
            .aggregate_identity(local.id())
            .is_some()
    );
}

#[test]
fn nominal_extension_accepts_content_change_without_reading_content() {
    let owner = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .expect("bound input");
    let reservation = reserve_nominal_fixture(&owner, "Changed");
    let receipt = reservation.receipt();
    let id = reservation.id();
    construction
        .admit_nominal(&receipt)
        .expect("reserved identity");
    let shell = owner
        .records()
        .aggregate_record(id)
        .expect("original shell");
    let stale_records = owner.records();
    stale_records
        .aggregate_record(id)
        .expect("pin original shell");
    let stale_content = stale_records.input_receipt();
    let mut builder = reservation.begin_member_completion();
    builder
        .complete_fields_from_template()
        .expect("the nominal fixture has an empty field product");
    let mut prepared = owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
        .expect("prepare actual publication");
    let publication = owner
        .admit_instance_finalization(&mut prepared)
        .expect("admit actual publication")
        .apply();
    let members = publication.members();
    publication.release();
    let finalized = owner
        .records()
        .aggregate_record(id)
        .expect("final definition");
    assert!(
        !Arc::ptr_eq(&shell, &finalized),
        "publication replaces S with F"
    );
    assert!(!shell.source_complete);
    assert!(finalized.source_complete);
    assert_eq!(
        finalized.instance_state(),
        Some(crate::AggregateInstanceState::Finalized(receipt.key()))
    );
    assert_eq!(construction.admit_nominal(&receipt), Ok(()));
    assert_eq!(
        construction.admit_nominal(
            &owner
                .nominal_receipt(id, receipt.key())
                .expect("reused receipt")
        ),
        Ok(())
    );
    assert!(
        construction.records().aggregate_record(id).is_none(),
        "successful publication does not silently admit Content"
    );
    assert_eq!(
        owner.edit_aggregate(id, &stale_content).err(),
        Some(AggregateWriteError::Changed(id))
    );
    construction
        .admit_published_members(members)
        .expect("explicit Content admission");
    assert!(Arc::ptr_eq(
        &finalized,
        &construction
            .records()
            .aggregate_record(id)
            .expect("published Content")
    ));
}

#[test]
fn nominal_receipts_are_owner_bound_across_image_builders() {
    let owner = SemanticStoreOwner::new();
    let reservation = reserve_nominal_fixture(&owner, "Captured");
    let receipt = reservation.receipt();
    let snapshot = Arc::new(owner.snapshot());
    assert_eq!(snapshot.owner_id(), owner.owner_id());
    let input = owner.construction_for_image(Arc::clone(&snapshot)).unwrap();
    assert_eq!(input.admit_nominal(&receipt), Ok(()));
    let copy_owner = SemanticStoreOwner::from_fixture_stores(snapshot.stores().clone());
    let copy_input = copy_owner
        .construction_for_image(Arc::new(copy_owner.snapshot()))
        .unwrap();
    let copy_receipt = copy_owner
        .nominal_receipt(receipt.id(), receipt.key())
        .unwrap();
    assert_ne!(copy_owner.universe_id(), owner.universe_id());
    assert_eq!(
        copy_input.admit_nominal(&receipt),
        Err(SemanticInputError::NominalIssuerMismatch)
    );
    assert_eq!(
        input.admit_nominal(&copy_receipt),
        Err(SemanticInputError::NominalIssuerMismatch)
    );
    assert_eq!(copy_input.admit_nominal(&copy_receipt), Ok(()));
    let mut copy = snapshot.builder();
    assert_ne!(copy.owner_id(), owner.owner_id());
    assert_eq!(copy.universe_id(), snapshot.universe_id());
    assert_eq!(
        copy.construction().admit_nominal(&receipt),
        Err(SemanticInputError::NominalIssuerMismatch)
    );
    let image = Arc::new(copy.finish());
    assert!(matches!(
        owner.construction_for_image(image),
        Err(SemanticInputError::DifferentOwner)
    ));
}

#[test]
fn nominal_extension_retains_failed_shell_under_original_identity() {
    let owner = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .expect("bound input");
    let reservation = reserve_nominal_fixture(&owner, "Failed");
    let receipt = reservation.receipt();
    construction
        .admit_nominal(&receipt)
        .expect("reserved identity");
    assert!(owner.aggregates_mut().abort_instance(receipt.id()));
    assert_eq!(
        owner.aggregates().state(receipt.id()),
        Some(crate::AggregateInstanceState::Failed(receipt.key()))
    );
    assert_eq!(construction.admit_nominal(&receipt), Ok(()));
    assert!(
        construction
            .records()
            .aggregate_identity(receipt.id())
            .is_some()
    );
    assert!(
        construction
            .records()
            .aggregate_record(receipt.id())
            .is_none()
    );
    assert!(
        owner.nominal_receipt(receipt.id(), receipt.key()).is_none(),
        "a failed producer cannot mint a new ready/constructing receipt"
    );
}

#[test]
fn observed_extension_keeps_historical_shell_but_refuses_to_select_it_again() {
    let owner = SemanticStoreOwner::new();
    let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
    let mut construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let reservation = reserve_nominal_fixture(&owner, "Historical");
    let nominal = reservation.receipt();
    construction.admit_nominal(&nominal).unwrap();
    let ty = construction.intern_type(Type::Aggregate {
        definition: nominal.id(),
        arguments: vec![crate::AggregateArgument::Type(scalar).into_type_identity()],
    });
    let pointer = construction.intern_type(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    let selected = construction
        .records()
        .selected_values([pointer], [])
        .unwrap();
    let mut baseline = construction.records().input_receipt();
    baseline.merge_selected(&selected).unwrap();
    let image = construction.freeze_selected(&baseline).unwrap();
    let child = image.image_records().selected_nominal_types([ty]).unwrap();
    assert!(owner.aggregates_mut().abort_instance(nominal.id()));
    let (extended, retained, observed) = image
        .extend_selected_observing(&owner, &baseline, [scalar], [])
        .unwrap();
    assert!(extended.authenticates(&retained).is_ok());
    let observed = observed.expect("the child selected a scalar root");
    assert!(extended.authenticates(&observed).is_ok());
    assert!(observed.type_ids().any(|id| id == scalar));
    // The parent receives the child's real reads, not everything in its image.
    assert!(
        image
            .extend_selected(&owner, &baseline, [scalar], [&observed])
            .is_ok()
    );
    assert!(
        matches!(image.extend_selected(&owner, &baseline, [scalar], [&retained]),
        Err(SemanticInputError::ChangedAggregateIdentity(id)) if id == nominal.id())
    );
    let (ordinary, receipt) = image
        .extend_selected(&owner, &baseline, [scalar], [])
        .unwrap();
    assert!(ordinary.authenticates(&receipt).is_ok());
    assert!(extended.image_records().type_record(scalar).is_some());
    assert!(
        matches!(image.extend_selected_observing(&owner, &baseline, [scalar], [&child]),
        Err(SemanticInputError::ChangedAggregateIdentity(id)) if id == nominal.id())
    );
    assert!(
        matches!(image.extend_selected_observing(&owner, &baseline, [pointer], []),
        Err(SemanticInputError::ChangedAggregateIdentity(id)) if id == nominal.id())
    );
}

#[test]
fn captured_image_authenticates_live_pins_after_unrelated_appends() {
    let owner = SemanticStoreOwner::new();
    let mut demanded = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Demanded".into(),
            source_fingerprint: 61,
        })
        .expect("reserve demanded aggregate");
    let demanded_id = demanded.id();
    demanded.definition_mut().source_complete = true;
    demanded
        .publish(owner.records().input_receipt())
        .expect("publish demanded aggregate");

    let records = owner.records();
    let demanded_record = records
        .aggregate_record(demanded_id)
        .expect("read demanded aggregate");
    let receipt = records.input_receipt();
    assert_eq!(receipt.image_revision, None);

    owner.intern_type(Type::Unknown {
        name: "unrelated appended type".into(),
    });
    owner.intern_constant(ConstantValue::Integer(BigInt::from(73)));
    let mut unread = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Unread".into(),
            source_fingerprint: 62,
        })
        .expect("reserve unread aggregate");
    unread.definition_mut().source_complete = true;
    unread
        .publish(owner.records().input_receipt())
        .expect("publish unread aggregate");

    let image = owner.snapshot();
    let captured = image
        .aggregates()
        .get(demanded_id)
        .expect("captured demanded aggregate");
    assert!(Arc::ptr_eq(&demanded_record, captured));
    assert_eq!(image.authenticates_aggregate_inputs(&receipt), Ok(()));
}

#[test]
fn captured_image_rejects_a_receipt_from_another_owner() {
    let first_owner = SemanticStoreOwner::new();
    let aggregate_key = AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "SameLocalId".into(),
        source_fingerprint: 63,
    };
    let mut first = first_owner
        .reserve_aggregate(aggregate_key.clone())
        .expect("reserve first owner's aggregate");
    first.definition_mut().source_complete = true;
    first
        .publish(first_owner.records().input_receipt())
        .expect("publish first owner's aggregate");
    let image = first_owner.snapshot();

    let second_owner = SemanticStoreOwner::new();
    let mut second = second_owner
        .reserve_aggregate(aggregate_key)
        .expect("reserve second owner's aggregate");
    let second_id = second.id();
    second.definition_mut().source_complete = true;
    second
        .publish(second_owner.records().input_receipt())
        .expect("publish second owner's aggregate");
    let second_records = second_owner.records();
    second_records
        .aggregate_record(second_id)
        .expect("read second owner's aggregate");
    let foreign_receipt = second_records.input_receipt();

    assert_eq!(
        image.authenticates_aggregate_inputs(&foreign_receipt),
        Err(SemanticInputError::DifferentOwner)
    );
}

#[test]
fn captured_image_reports_a_missing_demanded_aggregate() {
    let owner = SemanticStoreOwner::new();
    let before_aggregate = owner.snapshot();

    let mut later = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "AddedAfterCapture".into(),
            source_fingerprint: 64,
        })
        .expect("reserve aggregate after capture");
    let id = later.id();
    later.definition_mut().source_complete = true;
    later
        .publish(owner.records().input_receipt())
        .expect("publish aggregate after capture");
    let records = owner.records();
    records.aggregate_record(id).expect("read new aggregate");
    let receipt = records.input_receipt();

    assert_eq!(
        before_aggregate.authenticates_aggregate_inputs(&receipt),
        Err(SemanticInputError::MissingAggregate(id))
    );
}

#[test]
fn captured_image_receipts_require_the_exact_image_revision() {
    let owner = SemanticStoreOwner::new();
    let mut aggregate = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "StableAggregate".into(),
            source_fingerprint: 65,
        })
        .expect("reserve aggregate");
    let id = aggregate.id();
    aggregate.definition_mut().source_complete = true;
    aggregate
        .publish(owner.records().input_receipt())
        .expect("publish aggregate");

    let old_image = owner.snapshot();
    let old_records = old_image.records();
    old_records
        .aggregate_record(id)
        .expect("read aggregate from old image");
    let old_receipt = old_records.input_receipt();
    assert_eq!(
        old_image.authenticates_aggregate_inputs(&old_receipt),
        Ok(())
    );

    owner.intern_type(Type::Unknown {
        name: "new image revision".into(),
    });
    let new_image = owner.snapshot();
    assert!(new_image.revision() > old_image.revision());
    assert_eq!(
        new_image.authenticates_aggregate_inputs(&old_receipt),
        Err(SemanticInputError::DifferentImage)
    );
}

#[test]
fn captured_old_pins_survive_reload_and_reject_replaced_demands() {
    let owner = SemanticStoreOwner::new();
    let mut initial = owner
        .reserve_aggregate(AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Reloaded".into(),
            source_fingerprint: 66,
        })
        .expect("reserve aggregate");
    let id = initial.id();
    initial.definition_mut().source_complete = true;
    initial.definition_mut().notes = vec!["captured version".into()];
    initial
        .publish(owner.records().input_receipt())
        .expect("publish initial aggregate");

    let old_image = owner.snapshot();
    let old_image_records = old_image.records();
    old_image_records
        .aggregate_record(id)
        .expect("read pinned aggregate from old image");
    let old_image_receipt = old_image_records.input_receipt();
    let old_live_records = owner.records();
    let old_live_record = old_live_records
        .aggregate_record(id)
        .expect("read live aggregate before reload");
    let old_live_receipt = old_live_records.input_receipt();
    assert_eq!(old_live_receipt.image_revision, None);
    assert!(Arc::ptr_eq(
        &old_live_record,
        &old_image_records.aggregate_record(id).unwrap()
    ));

    let mut replacement = old_live_record.as_ref().clone();
    replacement.notes = vec!["replacement version".into()];
    owner.aggregates_mut().restore(id, Arc::new(replacement));
    let new_image = owner.snapshot();

    assert_eq!(
        old_image.authenticates_aggregate_inputs(&old_image_receipt),
        Ok(()),
        "the captured image keeps authenticating its own pins after live reload"
    );
    assert_eq!(
        old_image.authenticates_aggregate_inputs(&old_live_receipt),
        Ok(()),
        "an untagged live receipt still matches the exact record in the old image"
    );
    assert_eq!(
        new_image.authenticates_aggregate_inputs(&old_live_receipt),
        Err(SemanticInputError::ChangedAggregate(id)),
        "capturing after replacement must reject the old demanded Arc"
    );
}

#[test]
fn empty_aggregate_receipts_validate_identity_without_claiming_readiness() {
    let owner = SemanticStoreOwner::new();
    let live_empty = owner.records().input_receipt();
    assert!(live_empty.aggregates.is_empty());

    let image = owner.snapshot();
    assert_eq!(
        image.authenticates_aggregate_inputs(&live_empty),
        Ok(()),
        "an empty live receipt has no mutable aggregate demand"
    );
    let image_empty = image.records().input_receipt();
    assert_eq!(image_empty.image_revision, Some(image.revision()));
    assert_eq!(image.authenticates_aggregate_inputs(&image_empty), Ok(()));

    let other_owner = SemanticStoreOwner::new();
    let other_image = other_owner.snapshot();
    assert_eq!(
        other_image.authenticates_aggregate_inputs(&live_empty),
        Err(SemanticInputError::DifferentOwner)
    );

    owner.intern_constant(ConstantValue::Integer(BigInt::from(91)));
    let later_image = owner.snapshot();
    assert_eq!(
        later_image.authenticates_aggregate_inputs(&image_empty),
        Err(SemanticInputError::DifferentImage),
        "an image-tagged empty receipt still names its exact image"
    );
}

#[test]
fn nonblocking_write_distinguishes_held_and_poisoned_owner() {
    let owner = SemanticStoreOwner::new();
    let held = owner.write();
    assert!(matches!(
        owner.try_write(),
        Err(SemanticStoreWriteRefusal::OwnerBusy)
    ));
    drop(held);
    let ty = owner
        .try_write()
        .expect("released owner")
        .intern_type(Type::Primitive(PrimitiveType::S32));
    assert!(matches!(
        owner.read().types.get(ty),
        Some(Type::Primitive(PrimitiveType::S32))
    ));
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _held = owner.write();
        panic!("poison semantic store owner");
    }));
    assert!(panic.is_err());
    assert!(matches!(
        owner.try_write(),
        Err(SemanticStoreWriteRefusal::OwnerPoisoned)
    ));
}

#[test]
fn write_snapshot_keeps_its_values_and_revision() {
    let owner = SemanticStoreOwner::new();
    let mut write = owner.write();
    let old_constant = write.intern_constant(ConstantValue::Integer(BigInt::from(19)));
    let old_image = write.snapshot();

    let mut write = owner.write();
    assert!(write.revision() > old_image.revision());
    let new_constant = write.intern_constant(ConstantValue::Integer(BigInt::from(73)));
    let new_image = write.snapshot();

    assert_eq!(
        old_image.constants().get(old_constant),
        Some(&ConstantValue::Integer(BigInt::from(19)))
    );
    assert!(old_image.constants().get(new_constant).is_none());
    assert_eq!(
        new_image.constants().get(old_constant),
        Some(&ConstantValue::Integer(BigInt::from(19)))
    );
    assert_eq!(
        new_image.constants().get(new_constant),
        Some(&ConstantValue::Integer(BigInt::from(73)))
    );
    assert_eq!(old_image.owner_id(), new_image.owner_id());
    assert!(new_image.revision() > old_image.revision());
}

#[test]
fn discarded_draft_preserves_published_siblings_and_retained_records() {
    let owner = SemanticStoreOwner::new();
    let old_type = owner.intern_type(Type::Unknown {
        name: "BeforeRestore".into(),
    });
    let old_constant = owner.intern_constant(ConstantValue::Integer(BigInt::from(19)));
    let aggregate_key = AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Restored".into(),
        source_fingerprint: 41,
    };
    let mut initial = owner
        .reserve_aggregate(aggregate_key.clone())
        .expect("reserve initial aggregate");
    let aggregate = initial.id();
    initial.definition_mut().source_complete = true;
    initial.definition_mut().notes = vec!["before".into()];
    initial
        .publish(owner.records().input_receipt())
        .expect("publish initial aggregate");
    let retained = owner.records().aggregate_record(aggregate).unwrap();

    let mut changed = retained.as_ref().clone();
    changed.notes = vec!["after".into()];
    owner.aggregates_mut().restore(aggregate, Arc::new(changed));

    let mut tail = owner
        .reserve_aggregate(AggregateKey {
            qualified_name: "Rolled_Back".into(),
            source_fingerprint: 42,
            ..aggregate_key.clone()
        })
        .expect("reserve tail aggregate");
    let tail_id = tail.id();
    tail.definition_mut().source_complete = true;
    tail.definition_mut().notes = vec!["committed sibling".into()];
    tail.publish(owner.records().input_receipt())
        .expect("publish tail aggregate");

    let records = owner.records();
    records
        .aggregate_record(aggregate)
        .expect("pin active input");
    let active_inputs = records.input_receipt();
    let mut pending = owner
        .edit_aggregate(aggregate, &active_inputs)
        .expect("claim private aggregate draft");
    pending.definition_mut().notes = vec!["stale".into()];

    let nominal_identity = crate::NominalDefinitionIdentity::fresh_private();
    let new_type = owner.intern_type(Type::Distinct {
        name: "AfterRestore".into(),
        nominal_identity,
        underlying: old_type,
        variant_flags: 0,
    });
    let new_constant = owner.intern_constant(ConstantValue::Integer(BigInt::from(73)));
    let retained_type = owner.records().type_record(new_type).unwrap();
    let retained_constant = owner.records().constant_record(new_constant).unwrap();
    drop(pending);
    assert_eq!(retained.notes, ["before"]);
    assert_eq!(
        owner.records().aggregate_record(aggregate).unwrap().notes,
        ["after"]
    );
    assert!(Arc::ptr_eq(
        &retained_type,
        &owner.records().type_record(new_type).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &retained_constant,
        &owner.records().constant_record(new_constant).unwrap()
    ));
    assert_eq!(
        owner.records().constant_record(new_constant).as_deref(),
        Some(&ConstantValue::Integer(BigInt::from(73)))
    );
    assert!(owner.records().type_record(new_type).is_some());
    let tail = owner
        .records()
        .aggregate_record(tail_id)
        .expect("discarding a draft keeps its published sibling");
    assert!(tail.source_complete);
    assert_eq!(tail.notes, ["committed sibling"]);
    assert_eq!(
        owner.intern_type(Type::Unknown {
            name: "BeforeRestore".into(),
        }),
        old_type
    );
    assert_eq!(
        owner.intern_type(Type::Distinct {
            name: "AfterRestore".into(),
            nominal_identity,
            underlying: old_type,
            variant_flags: 0,
        }),
        new_type
    );
    assert_eq!(
        owner.intern_constant(ConstantValue::Integer(BigInt::from(73))),
        new_constant
    );
    assert_eq!(
        owner.records().constant_record(old_constant).as_deref(),
        Some(&ConstantValue::Integer(BigInt::from(19)))
    );

    let later = owner
        .reserve_aggregate(AggregateKey {
            qualified_name: "AfterRestore".into(),
            source_fingerprint: 43,
            ..aggregate_key
        })
        .expect("reserve after restoration");
    assert!(later.id().0 > tail_id.0);
}

#[test]
fn stable_records_survive_owner_reentry_and_canonicalize_values() {
    let owner = SemanticStoreOwner::new();
    let mut construction = owner.construction();
    let ty = construction.intern_type(Type::ArrayView {
        element: TypeInterner::new()
            .find(&Type::Primitive(crate::PrimitiveType::S64))
            .unwrap(),
    });
    let constant = construction.intern_constant(ConstantValue::Integer(BigInt::from(73)));
    let records = construction.records();
    let retained_type = records.type_record(ty).expect("interned type");
    let retained_constant = records
        .constant_record(constant)
        .expect("interned constant");
    drop(construction);

    assert_eq!(owner.intern_type((*retained_type).clone()), ty);
    assert_eq!(
        owner.intern_constant((*retained_constant).clone()),
        constant
    );
    assert_eq!(*retained_constant, ConstantValue::Integer(BigInt::from(73)));
}

#[test]
fn owner_identity_does_not_reacquire_the_store_lock() {
    let owner = SemanticStoreOwner::new();
    let stores = owner.read();

    assert_eq!(owner.owner_id(), stores.owner_id());
    assert_eq!(owner.universe_id(), stores.universe_id());
}

#[test]
fn direct_value_selection_retains_exact_nominal_and_value_pins_without_a_tracker() {
    let owner = SemanticStoreOwner::new();
    let aggregate = allocate_code_node_record(&owner, 64811, false);
    let ty = owner.intern_type(Type::Aggregate {
        definition: aggregate,
        arguments: vec![],
    });
    let value = owner.intern_constant(ConstantValue::Integer(41.into()));
    let expected = owner.records().selected_values([ty], [value]).unwrap();
    let mut counters = jai_base::BuildCounters::default();
    let bucket = jai_base::BuildCounterOwner::new(
        jai_base::BuildWorld::Host,
        jai_base::BuildPhase::SemanticFacts,
    );
    counters.with_active(|| {
        jai_base::BuildCounters::with_current_owner(bucket, || {
            let selected = owner.selected_values([ty, ty], [value]).unwrap();
            assert!(expected.same_inputs(&selected));
            assert_eq!(selected.nominal_aggregates[0].0, aggregate);
            assert!(selected.aggregates.is_empty());
            assert!(Arc::ptr_eq(&expected.types[0].1, &selected.types[0].1));
            assert!(Arc::ptr_eq(
                &expected.constants[0].1,
                &selected.constants[0].1
            ));
            assert!(matches!(
                owner.selected_values([], [ConstId::Interned(u32::MAX)]),
                Err(SemanticInputError::MissingConstant(_))
            ));
        })
    });
    assert_eq!(
        counters
            .buckets()
            .iter()
            .map(|bucket| bucket
                .values
                .get(jai_base::BuildCounter::RecordReadTrackerConstructions))
            .sum::<u64>(),
        0
    );
}

#[test]
fn scoped_value_closure_keeps_exact_observations_and_admitted_backing() {
    let owner = SemanticStoreOwner::new();
    let aggregate = allocate_code_node_record(&owner, 64812, false);
    let ty = owner.intern_type(Type::Aggregate {
        definition: aggregate,
        arguments: vec![],
    });
    let snapshot = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&snapshot)).unwrap();
    let pointer = construction.intern_type(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    let constant = construction.intern_constant(ConstantValue::Type(pointer));
    assert!(snapshot.types().get(pointer).is_none());
    let scope = construction.record_scope().unwrap();
    let before = scope.input_receipt();
    let observation = scope.begin_observation();
    let reader = scope.observing(&observation).unwrap();
    let selected = reader
        .selected_values([pointer, ty], [constant, constant])
        .unwrap();
    assert!(selected.same_inputs(&reader.observed_input_receipt().unwrap()));
    assert!(before.same_inputs(&scope.input_receipt()));
    assert_eq!(selected.nominal_aggregates[0].0, aggregate);
    assert!(selected.aggregates.is_empty());
    let frozen = construction.freeze_selected(&selected).unwrap();
    frozen.authenticates(&selected).unwrap();
    let later = owner.intern_type(Type::FixedArray {
        element: ty,
        length: 3,
    });
    assert!(
        matches!(reader.selected_values([later], []), Err(SemanticInputError::MissingType(id)) if id == later)
    );
}

#[test]
fn live_value_scopes_record_ids_but_snapshot_the_exact_issued_records() {
    let owner = SemanticStoreOwner::new();
    let id = owner.intern_constant(ConstantValue::Integer(41.into()));
    let issued = owner.current_constant(id).unwrap();
    let reader = owner.records();
    let construction = owner.construction();
    assert!(Arc::ptr_eq(&reader.constant_record(id).unwrap(), &issued));
    assert!(Arc::ptr_eq(
        &construction.constant_record(id).unwrap(),
        &issued
    ));
    assert!(matches!(
        reader.constants.lock().unwrap().get(&id),
        Some(None)
    ));
    assert!(matches!(
        construction.constants.lock().unwrap().get(&id),
        Some(None)
    ));
    let old = owner.snapshot();
    let archived = old.records();
    assert!(Arc::ptr_eq(&archived.constant_record(id).unwrap(), &issued));
    assert!(matches!(
        archived.constants.lock().unwrap().get(&id),
        Some(Some(_))
    ));
    {
        let mut writer = owner.write();
        let table = &mut writer.fixture_stores_mut().constants;
        *table = ConstantInterner::new();
        assert_eq!(table.intern(ConstantValue::Integer(42.into())), id);
    }
    assert_ne!(owner.current_constant(id).unwrap(), issued);
    assert!(Arc::ptr_eq(&reader.constant_record(id).unwrap(), &issued));
    assert!(Arc::ptr_eq(&reader.input_receipt().constants[0].1, &issued));
    assert!(Arc::ptr_eq(
        &construction.input_receipt().constants[0].1,
        &issued
    ));
    let raw = owner.records();
    raw.constant_record(id).unwrap();
    assert!(matches!(
        raw.constants.lock().unwrap().get(&id),
        Some(Some(_))
    ));
}

#[test]
fn live_record_tracker_construction_is_counted_at_the_owner_boundary() {
    let owner = SemanticStoreOwner::new();
    let mut counters = jai_base::BuildCounters::default();
    let counter_owner = jai_base::BuildCounterOwner::new(
        jai_base::BuildWorld::Host,
        jai_base::BuildPhase::SemanticFacts,
    );

    counters.with_active(|| {
        jai_base::BuildCounters::with_current_owner(counter_owner, || {
            let _records = owner.records();
        });
    });

    let bucket = counters
        .buckets()
        .iter()
        .find(|bucket| bucket.owner == counter_owner)
        .expect("the live tracker construction is assigned to its phase");
    assert_eq!(
        bucket
            .values
            .get(jai_base::BuildCounter::RecordReadTrackerConstructions),
        1
    );
}

mod ownership;

mod publication;

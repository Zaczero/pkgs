//! Reserved source-member completion and frozen instance publication provenance.

use super::*;

#[test]
fn reserved_member_writer_publishes_namespace_then_finalizes_the_same_concrete_instance() {
    reserved_member_preview_matches_committed_freeze(false);
}

#[test]
fn reserved_member_preview_preserves_content_that_closed_the_issued_shape() {
    reserved_member_preview_matches_committed_freeze(true);
}

fn reserved_member_preview_matches_committed_freeze(seal_shape: bool) {
    let owner = SemanticStoreOwner::new();
    let reservation = reserve_nominal_fixture(&owner, "Source_Family_Instance");
    let nominal = reservation.receipt();
    let aggregate = reservation.id();
    let context = reservation.context().clone();
    let ty = owner.intern_type(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    let inputs = owner.records().input_receipt();
    let independent = owner.declare_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Independent_Content_Reader_Layout".into(),
        source_fingerprint: 992,
    });
    let consumer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    consumer.admit_nominal(&nominal).unwrap();
    let consumer_records = consumer.records();
    let independent_record = consumer_records.aggregate_record(independent).unwrap();
    let original_content = consumer_records
        .source_content_pending_read(aggregate)
        .unwrap()
        .expect("the reserved concrete source retains its original Content request");
    let guard = owner.read();
    let refused = match owner.edit_reserved_source_members(reservation, &inputs) {
        Ok(_) => panic!("writer admission must retain a busy reservation"),
        Err(refused) => refused,
    };
    assert_eq!(
        refused.reason,
        crate::SourceMemberPublicationError::OwnerBusy
    );
    assert_eq!(refused.reservation.context(), &context);
    drop(guard);
    let mut writer = owner
        .edit_reserved_source_members(refused.reservation, &inputs)
        .unwrap_or_else(|refused| panic!("reservation writer: {}", refused.reason));
    writer.set_body_members(
        crate::AggregateBodyMemberBuilder::default()
            .finish()
            .unwrap(),
    );
    let candidate = writer.selected_member_namespace(ty, &inputs).unwrap();
    consumer
        .admit_selected_member_namespace(&candidate)
        .unwrap();
    let inputs = candidate.read_receipt();
    let mut namespace = owner
        .prepare_source_namespace(writer, &inputs)
        .unwrap_or_else(|refused| panic!("namespace preparation: {}", refused.reason));
    let applied = owner.admit_source_members(&mut namespace).unwrap().apply();
    let crate::SourceMemberPublication::Namespace(published_namespace) = applied.publication()
    else {
        panic!("actual source namespace publication")
    };
    applied.release();
    assert!(matches!(
        owner.aggregates().state(aggregate),
        Some(crate::AggregateInstanceState::Constructing(_))
    ));
    assert!(matches!(
        owner.select_instance_members(&nominal),
        Err(SemanticInputError::MemberProductUnavailable {
            error: crate::MemberProductUnavailable::Pending,
            ..
        })
    ));
    let mut writer = namespace.into_draft();
    let shape = if seal_shape {
        writer.seal_source_member_shape(ty, &inputs).unwrap()
    } else {
        writer.selected_member_shape(ty, &inputs).unwrap()
    };
    assert!(shape.uses_namespace(&candidate));
    consumer.admit_selected_member_shape(&shape).unwrap();
    writer.source_complete = true;
    let mut content = owner
        .prepare_source_members(writer, &published_namespace, &inputs, &[])
        .unwrap_or_else(|refused| panic!("concrete content preparation: {}", refused.reason));
    let applied = owner.admit_source_members(&mut content).unwrap().apply();
    let crate::SourceMemberPublication::Members(published) = applied.publication() else {
        panic!("actual concrete Content publication")
    };
    assert!(shape.definition().same_member_shape(published.definition()));
    assert!(matches!(
        published.definition().instance_state(),
        Some(crate::AggregateInstanceState::Finalized(_))
    ));
    assert_eq!(published.definition().instance_context(), Some(&context));
    applied.release();
    let before = consumer_records.input_receipt();
    let admission = consumer
        .prepare_source_content(&consumer_records, &original_content, &published)
        .unwrap();
    let selected = admission.receipt().clone();
    assert!(selected.contains_source_content(aggregate));
    assert!(!selected.pins_aggregate(published.definition()));
    assert!(selected.pins_aggregate(&independent_record));
    let preview = admission.preview_image(&consumer, &selected).unwrap();
    drop(admission);
    assert!(before.same_inputs(&consumer_records.input_receipt()));

    // Match the prepared unit consumer: resume the selected image, readmit
    // its combined receipt, then freeze the admitted input for metadata.
    let resume_selected = |image: &SemanticConstructionImage| {
        let construction = image.fork_for_construction(&owner).unwrap();
        let admitted = construction
            .readmit_inputs(&construction, &selected)
            .unwrap();
        assert!(admitted.contains_source_content(aggregate));
        construction.freeze_selected(&admitted).unwrap()
    };
    let preview = resume_selected(&preview);

    // Same nominal and geometry are not a certificate for a different
    // whole-record allocation. A refusal must leave the reader alone.
    let isolated = consumer.record_scope().unwrap();
    let wrong = Arc::new(published.definition().as_ref().clone());
    isolated
        .aggregates
        .lock()
        .unwrap()
        .insert(aggregate, Arc::clone(&wrong));
    let before_refusal = isolated.input_receipt();
    assert!(matches!(
        consumer.prepare_source_content(&isolated, &original_content, &published),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate,
    ));
    assert!(before_refusal.same_inputs(&isolated.input_receipt()));

    let observation = consumer_records.begin_observation();
    let observing = consumer_records.observing(&observation).unwrap();
    let applied = consumer
        .prepare_source_content(&observing, &original_content, &published)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(&applied, published.definition()));
    let committed = resume_selected(&consumer.freeze_selected(&selected).unwrap());
    for image in [&preview, &committed] {
        let physical = image.image_records().aggregate_record(aggregate).unwrap();
        let expected = if seal_shape {
            published.definition()
        } else {
            shape.definition()
        };
        assert!(Arc::ptr_eq(&physical, expected));
        let construction = image.fork_for_construction(&owner).unwrap();
        assert!(matches!(
            construction.records().closed_source_content_read(aggregate).unwrap(),
            Some(crate::SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, published.definition())
        ));
    }
    let observed = observing.observed_input_receipt().unwrap();
    assert!(observed.contains_source_content(aggregate));
    assert!(!observed.pins_aggregate(published.definition()));
    assert!(!observed.pins_aggregate(&independent_record));
    assert!(Arc::ptr_eq(
        &consumer_records.aggregates.lock().unwrap()[&aggregate],
        published.definition(),
    ));
    let Some(crate::SourceContentRead::Ready(consumed)) =
        consumer_records.source_content_read(aggregate).unwrap()
    else {
        panic!("the same source consumer must admit actual finalized Content");
    };
    assert!(Arc::ptr_eq(&consumed, published.definition()));
    assert!(matches!(
        consumed.instance_state(),
        Some(crate::AggregateInstanceState::Finalized(_))
    ));
    assert!(
        consumer_records
            .input_receipt()
            .contains_source_content(aggregate)
    );
    let finalized = owner.select_instance_members(&nominal).unwrap();
    assert!(Arc::ptr_eq(&finalized.definition, published.definition()));
    assert_eq!(owner.aggregates().counters().finalizations, 1);
}

#[test]
fn reserved_member_retirement_settles_the_actual_construction_before_writer_birth() {
    let owner = SemanticStoreOwner::new();
    let reservation = reserve_nominal_fixture(&owner, "Cancelled_Source_Instance");
    let aggregate = reservation.id();
    let key = reservation.key();
    let retired = owner
        .admit_reserved_source_retirement(&reservation)
        .unwrap()
        .apply();
    retired.release();
    assert_eq!(
        owner.aggregates().state(aggregate),
        Some(crate::AggregateInstanceState::Failed(key))
    );
    assert!(
        owner
            .select_instance_members(&reservation.receipt())
            .is_err()
    );
}

#[test]
fn checked_member_completion_retains_reservation_and_original_publication_inputs() {
    let owner = SemanticStoreOwner::new();
    let reservation = reserve_nominal_fixture(&owner, "Checked_Members");
    let nominal = reservation.receipt();
    let id = nominal.id();
    let context = reservation.context().clone();
    assert!(matches!(
        owner.select_instance_members(&nominal),
        Err(SemanticInputError::MemberProductUnavailable {
            aggregate,
            error: crate::MemberProductUnavailable::Pending,
        }) if aggregate == id,
    ));
    let foreign = SemanticStoreOwner::new();
    assert!(matches!(
        foreign.select_instance_members(&nominal),
        Err(SemanticInputError::NominalIssuerMismatch),
    ));
    let mut builder = reservation.begin_member_completion();
    assert_eq!(builder.id(), id);
    assert_eq!(builder.context(), &context);
    builder.complete_body_members(
        crate::AggregateBodyMemberBuilder::default()
            .finish()
            .unwrap(),
    );
    let inputs = owner.records().input_receipt();
    let guard = owner.write();
    let refused = match owner.prepare_instance_finalization(builder, &inputs) {
        Ok(_) => panic!("a busy owner cannot admit publication"),
        Err(refused) => refused,
    };
    assert_eq!(
        refused.reason,
        crate::AggregateFinalizationInputReason::OwnerBusy
    );
    assert_eq!(refused.input.id(), id);
    assert_eq!(refused.input.context(), &context);
    drop(guard);
    let mut prepared = owner
        .prepare_instance_finalization(refused.input, &inputs)
        .unwrap();
    let applied = owner
        .admit_instance_finalization(&mut prepared)
        .unwrap()
        .apply();
    let original = applied.members();
    applied.release();
    let published = owner.select_instance_members(&nominal).unwrap();
    assert!(Arc::ptr_eq(&original.definition, &published.definition));
    assert!(Arc::ptr_eq(&original.inputs, &published.inputs));
    assert_eq!(published.definition.instance_context(), Some(&context));
    owner.declare_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Unrelated_After_Publication".into(),
        source_fingerprint: 991,
    });
    let retained = owner.select_instance_members(&nominal).unwrap();
    assert!(
        Arc::ptr_eq(&retained.inputs, &original.inputs),
        "selection must not recapture newer global inputs"
    );
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    construction.admit_nominal(&nominal).unwrap();
    construction.admit_published_members(retained).unwrap();
    assert!(Arc::ptr_eq(
        construction
            .records()
            .aggregate_record(id)
            .as_ref()
            .unwrap(),
        &original.definition,
    ));
}

#[test]
fn source_ordered_arguments_use_the_selected_templates_own_binders() {
    let owner = SemanticStoreOwner::new();
    let reservation = reserve_nominal_fixture(&owner, "Argument_Order");
    let template = reservation.receipt().template().id;
    let substitution = reservation.own_arguments();
    let arguments = owner
        .aggregates()
        .arguments_from_substitution(template, substitution)
        .unwrap();
    assert_eq!(arguments.len(), 1);
    assert!(matches!(
        arguments[0],
        crate::AggregateArgument::Type(ty)
            if owner.types().get(ty) == Some(&Type::Primitive(PrimitiveType::S32)),
    ));
    let foreign = reserve_nominal_fixture(&owner, "Foreign_Arguments");
    assert!(
        owner
            .aggregates()
            .arguments_from_substitution(foreign.receipt().template().id, substitution,)
            .is_none()
    );
    assert!(
        owner
            .aggregates()
            .arguments_from_substitution(template, &crate::Substitution::new(Vec::new()).unwrap(),)
            .is_none()
    );
}

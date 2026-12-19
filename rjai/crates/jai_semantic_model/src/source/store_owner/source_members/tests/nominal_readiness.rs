//! Nominal readiness across owner-issued publications and captured source inputs.

use super::*;

fn finish_instance(
    owner: &SemanticStoreOwner,
    reservation: crate::AggregateInstanceReservation,
) -> crate::PublishedAggregateMembers {
    let mut builder = reservation.begin_member_completion();
    builder.complete_fields_from_template().unwrap();
    let mut prepared = owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
        .unwrap();
    let applied = owner
        .admit_instance_finalization(&mut prepared)
        .unwrap()
        .apply();
    let members = applied.members();
    applied.release();
    members
}

fn assert_nominal_views(
    construction: &SemanticConstruction<'_>,
    records: &SemanticRecords<'_>,
    aggregate: AggregateId,
    expected: bool,
) -> SemanticConstructionImage {
    assert_eq!(
        records.aggregate_has_resolved_type_identity(aggregate),
        expected
    );
    let frozen = construction
        .freeze_selected(&records.input_receipt())
        .unwrap();
    assert_eq!(
        frozen
            .image_records()
            .aggregate_has_resolved_type_identity(aggregate),
        expected
    );
    frozen
}

#[test]
fn issued_nominal_readiness_agrees_across_finalization_and_abort() {
    let owner = SemanticStoreOwner::new();
    let finalized = crate::source::store_owner::tests::reserve_nominal_fixture(&owner, "Finalized");
    let final_receipt = finalized.receipt();
    let template = final_receipt.template().id;
    let other_argument = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let failed = {
        let mut stores = owner.write();
        let issuer = stores.owner_id();
        let SemanticSourceStores {
            types,
            constants,
            aggregates,
        } = stores.fixture_stores_mut();
        let arguments = [crate::AggregateArgument::Type(other_argument)];
        let substitution = aggregates
            .substitution_from_arguments(template, &arguments, types)
            .unwrap();
        let crate::AggregateNominalRequest::Reserved(reservation) = aggregates
            .reserve_instance_with_context(
                issuer,
                template,
                &arguments,
                finalized.context().clone().with_own_arguments(substitution),
                types,
                constants,
            )
            .unwrap()
        else {
            panic!("different arguments must reserve a distinct nominal instance");
        };
        reservation
    };
    let failed_receipt = failed.receipt();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    construction.admit_nominal(&final_receipt).unwrap();
    construction.admit_nominal(&failed_receipt).unwrap();
    let records = construction.records();
    assert_nominal_views(&construction, &records, template, false);
    let constructing = assert_nominal_views(&construction, &records, finalized.id(), true);
    assert_nominal_views(&construction, &records, failed.id(), true);
    assert!(
        !records
            .input_receipt()
            .captures_source_body_content(finalized.id())
    );

    let members = finish_instance(&owner, *finalized);
    construction.admit_published_members(members).unwrap();
    // Selected nominal lookup retains the constructing shell, while frozen
    // content lookup sees the explicitly admitted finalized definition.
    assert!(matches!(
        records
            .nominal_aggregate_record(final_receipt.id())
            .unwrap()
            .instance_state(),
        Some(crate::AggregateInstanceState::Constructing(_))
    ));
    let frozen = assert_nominal_views(&construction, &records, final_receipt.id(), true);
    assert!(matches!(
        frozen
            .image_records()
            .aggregate_record(final_receipt.id())
            .unwrap()
            .instance_state(),
        Some(crate::AggregateInstanceState::Finalized(_))
    ));
    records.aggregate_record(final_receipt.id()).unwrap();
    assert!(
        records
            .input_receipt()
            .captures_source_body_content(final_receipt.id())
    );
    assert_nominal_views(&construction, &records, final_receipt.id(), true);
    assert!(matches!(
        constructing
            .image_records()
            .aggregate_record(final_receipt.id())
            .unwrap()
            .instance_state(),
        Some(crate::AggregateInstanceState::Constructing(_))
    ));

    let held = owner.read();
    assert_eq!(
        owner.try_abort_aggregate_instance(failed.id()),
        Err(crate::SemanticStoreWriteRefusal::OwnerBusy)
    );
    drop(held);
    assert_eq!(owner.try_abort_aggregate_instance(failed.id()), Ok(true));
    assert_eq!(
        owner.try_abort_aggregate_instance(final_receipt.id()),
        Ok(false)
    );
    construction.admit_nominal(&failed_receipt).unwrap();
    // Re-observing the live failure does not rewrite a captured nominal shell.
    assert_nominal_views(&construction, &records, failed.id(), true);
    assert!(
        !owner
            .records()
            .aggregate_has_resolved_type_identity(failed.id())
    );
    let failed_input = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    failed_input.admit_nominal(&failed_receipt).unwrap();
    let failed_records = failed_input.records();
    assert_nominal_views(&failed_input, &failed_records, failed.id(), false);
    assert!(
        owner
            .nominal_receipt(failed.id(), failed_receipt.key())
            .is_none(),
        "abort cannot issue a fresh successful nominal receipt"
    );
}

#[test]
fn nested_template_declarations_do_not_make_applications_ready() {
    let owner = SemanticStoreOwner::new();
    let instance = crate::source::store_owner::tests::reserve_nominal_fixture(&owner, "Nested");
    let template = instance.receipt().template().id;
    let word = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let bare = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: vec![],
    });
    let application = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: vec![crate::AggregateArgument::Type(word)],
    });
    let stores = owner.write();
    let declaration = |ty, value| crate::AggregateDeclaration {
        ty: crate::AggregateDeclarationType::Final(ty),
        value,
    };
    assert!(source_declaration_type_is_ready_in(
        &stores,
        &declaration(bare, crate::AggregateDeclarationValue::NonConstant)
    ));
    assert!(!source_declaration_type_is_ready_in(
        &stores,
        &declaration(application, crate::AggregateDeclarationValue::NonConstant)
    ));
    assert!(!source_declaration_type_is_ready_in(
        &stores,
        &declaration(bare, crate::AggregateDeclarationValue::OwnedConstant)
    ));
}

#[test]
fn application_member_retains_pending_and_ready_publications_through_nominal_completion() {
    use crate::MemberPathRecords;

    let owner = SemanticStoreOwner::new();
    let instance = crate::source::store_owner::tests::reserve_nominal_fixture(&owner, "Box");
    let nominal = instance.receipt();
    let word = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let raw = owner.intern_type(Type::Aggregate {
        definition: nominal.template().id,
        arguments: vec![crate::AggregateArgument::Type(word)],
    });
    let resolved = owner.intern_type(Type::Aggregate {
        definition: instance.id(),
        arguments: vec![crate::AggregateArgument::Type(word)],
    });
    let (holder, _, member) = source_record(&owner);
    let live = owner.records();
    live.aggregate_record(holder).unwrap();
    let mut draft = owner.edit_aggregate(holder, &live.input_receipt()).unwrap();
    set_field_type(&mut draft, 1, raw);
    draft.publish(live.input_receipt()).unwrap();

    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    construction.admit_nominal(&nominal).unwrap();
    let records = construction.records();
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(holder).unwrap()
    else {
        panic!("the source namespace has not been published");
    };
    let namespace = close_namespace(&owner, holder, &records.input_receipt());
    let selected_namespace = construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let SourceMemberTypeRead::Pending(pending) = records
        .source_member_type(&selected_namespace, member)
        .unwrap()
    else {
        panic!("the structural template application is not a checked nominal");
    };
    let old = construction
        .freeze_selected(&records.input_receipt())
        .unwrap();
    assert!(matches!(
        old.image_records()
            .source_member_type(&selected_namespace, member)
            .unwrap(),
        SourceMemberTypeRead::Pending(_)
    ));

    let mut draft = owner
        .edit_source_members(holder, &records.input_receipt())
        .unwrap();
    set_field_type(&mut draft, 1, resolved);
    let (slot, draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    drop(draft);
    let answer = construction
        .prepare_source_member(&records, &pending, &slot)
        .unwrap()
        .commit();
    assert_eq!(answer.ty(), resolved);
    assert!(namespace.same_publication(slot.namespace()));
    let ready = construction
        .freeze_selected(&records.input_receipt())
        .unwrap();
    let SourceMemberTypeRead::Ready(answer) = ready
        .image_records()
        .source_member_type(&selected_namespace, member)
        .unwrap()
    else {
        panic!("the issued member completion must be retained when frozen");
    };
    assert_eq!(answer.ty(), resolved);

    construction
        .admit_published_members(finish_instance(&owner, *instance))
        .unwrap();
    assert_nominal_views(&construction, &records, nominal.id(), true);
    assert!(matches!(
        old.image_records()
            .source_member_type(&selected_namespace, member)
            .unwrap(),
        SourceMemberTypeRead::Pending(_)
    ));
    let SourceMemberTypeRead::Ready(answer) = records
        .source_member_type(&selected_namespace, member)
        .unwrap()
    else {
        panic!("nominal completion must preserve the issued ready answer");
    };
    assert_eq!(answer.ty(), resolved);
    let mut draft = owner
        .edit_source_members(holder, &records.input_receipt())
        .unwrap();
    set_field_type(&mut draft, 1, word);
    let Err(refusal) =
        owner.prepare_source_member_slot(draft, &namespace, member, &records.input_receipt())
    else {
        panic!("an issued ready member type cannot be replaced");
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::NamespaceChanged(holder)
    );
}

#[test]
fn a_published_parameterized_header_cannot_replace_an_unpublished_image_shell() {
    let owner = SemanticStoreOwner::new();
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Header".into(),
            source_fingerprint: 7341,
        })
        .unwrap();
    let aggregate = draft.id();
    let stale = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert!(
        stale
            .records()
            .aggregate_identity(aggregate)
            .unwrap()
            .1
            .is_none()
    );
    draft.set_source(AggregateSourceId::new(7341, TextRange::new(0, 32)));
    complete_empty_member_products(draft.definition_mut());
    draft.parameters.push(crate::GenericParameter {
        name: "T".into(),
        origin: crate::GenericParameterOrigin::Named,
        ty: None,
        restriction: None,
        compile_time: false,
        identity: None,
        default: crate::GenericParameterDefault::Absent,
    });
    draft.publish(owner.records().input_receipt()).unwrap();
    let producer = owner.records();
    producer.aggregate_identity(aggregate).unwrap();
    assert!(matches!(
        stale.admit_selected_values(&producer.input_receipt()),
        Err(SemanticInputError::ChangedAggregateIdentity(id)) if id == aggregate
    ));
    let current = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert_nominal_views(&current, &current.records(), aggregate, false);
}

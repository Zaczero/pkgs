use super::*;
use crate::test_support::complete_empty_member_products;
use crate::{AggregateMemberExposure, AggregateMemberInitializerOccurrence, AggregateMemberLayout};

fn source_aggregate(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
    fields: &[(&str, TypeId)],
) -> (AggregateId, TypeId) {
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    let id = draft.id();
    let source = AggregateSourceId::new(fingerprint, TextRange::new(0, 80));
    draft.set_source(source);
    draft.source_complete = true;
    let mut product = MemberProductBuilder::new();
    for (ordinal, (name, ty)) in fields.iter().enumerate() {
        let identity = AggregateMemberId {
            source,
            range: TextRange::new(10 + ordinal * 20, 20 + ordinal * 20),
            ordinal: ordinal as u32,
        };
        product
            .push(AggregateMemberRecord::compiler_owned(
                identity,
                (*name).into(),
                FieldSpec {
                    ty: FieldTypeSpec::Known(*ty),
                    initialization: FieldInitializationSpec::ImplicitDefault,
                    union_tag: None.into(),
                    layout: AggregateMemberLayout {
                        alignment: None,
                        placement: crate::AggregateMemberPlacement::Absent,
                    },
                    exposure: AggregateMemberExposure::Direct,
                },
            ))
            .unwrap();
    }
    draft.set_template_fields(product.finish());
    complete_empty_member_products(draft.definition_mut());
    draft.publish(owner.records().input_receipt()).unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    (id, ty)
}

#[test]
fn completed_root_refuses_changed_direct_publication_and_preserves_unchanged_identity() {
    let owner = SemanticStoreOwner::new();
    let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let s64 = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Direct_Frozen", 64340, &[("value", s32)]);
    let records = owner.records();
    let original = records.aggregate_record(aggregate).unwrap();
    let inputs = records.input_receipt();
    let mut changed = owner.edit_aggregate(aggregate, &inputs).unwrap();
    set_field_type(&mut changed, 0, s64);
    assert!(matches!(
        changed.publish(inputs.clone()),
        Err(AggregateWriteError::Internal { aggregate: id, .. }) if id == aggregate
    ));
    let unchanged = owner.edit_aggregate(aggregate, &inputs).unwrap();
    unchanged.publish(inputs).unwrap();
    let current = owner.records().aggregate_record(aggregate).unwrap();
    assert!(Arc::ptr_eq(&current, &original));
    assert_eq!(current.field_member_at(0).unwrap().unwrap().ty(), Some(s32));
}

#[test]
fn completed_root_refuses_changed_source_publications_without_replacing_its_record() {
    let owner = SemanticStoreOwner::new();
    let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let s64 = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Source_Frozen", 64341, &[("value", s32)]);
    let original = owner.records().aggregate_record(aggregate).unwrap();
    for request in [
        SourcePublicationRequest::Namespace,
        SourcePublicationRequest::ClosedMembers { shape: None },
    ] {
        let inputs = owner.records().input_receipt();
        let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
        set_field_type(&mut draft, 0, s64);
        let refusal = owner
            .prepare_source_member_publication(
                draft,
                request,
                &inputs,
                SourcePublicationAcquisition::Try,
            )
            .err()
            .expect("completed source field cannot change");
        assert!(matches!(
            refusal.reason,
            SourceMemberPublicationError::Storage(ref storage) if matches!(storage.as_ref(), AggregateWriteError::Internal { aggregate: id, .. } if *id == aggregate)
        ));
        drop(refusal);
        let draft = owner.edit_source_members(aggregate, &inputs).unwrap();
        let prepared = owner
            .prepare_source_member_publication(
                draft,
                request,
                &inputs,
                SourcePublicationAcquisition::Try,
            )
            .unwrap_or_else(|refusal| panic!("{}", refusal.reason));
        publish(&owner, prepared);
        assert!(Arc::ptr_eq(
            &owner.records().aggregate_record(aggregate).unwrap(),
            &original,
        ));
    }
    assert!(Arc::ptr_eq(
        owner.aggregates().get(aggregate).unwrap(),
        &original
    ));
}

#[test]
fn completed_root_source_rebase_reports_internal_and_preserves_source_index() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _) = source_aggregate(&owner, "Rebase_Frozen", 64342, &[]);
    let original = owner.records().aggregate_record(aggregate).unwrap();
    let previous = original.source.unwrap();
    let changed = AggregateSourceId::new(64343, TextRange::new(5, 40));
    let mut aggregates = owner.aggregates_mut();
    let revision = aggregates.revision();
    assert!(matches!(
        aggregates.set_source(aggregate, changed),
        Err(AggregateWriteError::Internal { aggregate: id, .. }) if id == aggregate
    ));
    assert_eq!(aggregates.find_source(previous), Some(aggregate));
    assert_eq!(aggregates.find_source(changed), None);
    assert!(Arc::ptr_eq(aggregates.get(aggregate).unwrap(), &original));
    assert_eq!(aggregates.revision(), revision);
    aggregates.set_source(aggregate, previous).unwrap();
    assert_eq!(aggregates.revision(), revision);
}

#[test]
fn completed_source_publication_rejects_a_foreign_owner_before_installation() {
    let owner = SemanticStoreOwner::new();
    let foreign = SemanticStoreOwner::new();
    let (aggregate, _) = source_aggregate(&owner, "Owned_Frozen", 64344, &[]);
    let original = owner.records().aggregate_record(aggregate).unwrap();
    let inputs = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    let refusal = foreign
        .prepare_source_namespace(draft, &foreign.records().input_receipt())
        .err()
        .expect("foreign owner cannot publish the completed source");
    assert!(matches!(
        refusal.reason,
        SourceMemberPublicationError::Storage(ref storage) if matches!(storage.as_ref(), AggregateWriteError::DifferentOwner)
    ));
    drop(refusal);
    let records = owner.records();
    records.aggregate_record(aggregate).unwrap();
    let draft = owner
        .edit_aggregate(aggregate, &records.input_receipt())
        .unwrap();
    assert!(matches!(
        draft.publish(foreign.records().input_receipt()),
        Err(AggregateWriteError::DifferentOwner)
    ));
    assert!(Arc::ptr_eq(
        owner.aggregates().get(aggregate).unwrap(),
        &original
    ));
}

#[test]
fn batch_preflight_refuses_a_completed_edit_before_installing_an_earlier_valid_edit() {
    let owner = SemanticStoreOwner::new();
    let (first, ..) = source_record(&owner);
    let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let s64 = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (second, _) = source_aggregate(&owner, "Batch_Frozen", 64345, &[("value", s32)]);
    let records = owner.records();
    let first_before = records.aggregate_record(first).unwrap();
    let second_before = records.aggregate_record(second).unwrap();
    let inputs = records.input_receipt();
    let mut first_draft = owner.edit_aggregate(first, &inputs).unwrap();
    set_field_type(&mut first_draft, 0, s64);
    let first_publication = first_draft.prepare(inputs.clone()).unwrap();
    let second_draft = owner.edit_aggregate(second, &inputs).unwrap();
    let mut second_publication = second_draft.prepare(inputs).unwrap();
    // Inject a changed prepared product to exercise preflight independently of
    // the draft's earlier refusal. Neither record may be installed.
    let mut changed = second_publication.definition.as_ref().clone();
    let member = changed.template_fields().unwrap().members()[0].identity;
    changed.set_template_field_type(member, s64).unwrap();
    second_publication.definition = Arc::new(changed);
    let batch = AggregateWriteBatch::new(vec![first_publication, second_publication]).unwrap();
    let refusal = batch
        .publish()
        .expect_err("batch contains a completed edit");
    assert!(
        matches!(refusal.reason, AggregateWriteError::Internal { aggregate: id, .. } if id == second)
    );
    assert!(Arc::ptr_eq(
        owner.aggregates().get(first).unwrap(),
        &first_before
    ));
    assert!(Arc::ptr_eq(
        owner.aggregates().get(second).unwrap(),
        &second_before
    ));
    assert_eq!(
        owner
            .aggregates()
            .get(first)
            .unwrap()
            .field_member_at(0)
            .unwrap()
            .unwrap()
            .ty(),
        Some(s32)
    );
}

#[test]
fn issued_incomplete_source_completion_preserves_its_exact_predecessor_authority() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let s64 = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let image = Arc::new(owner.snapshot());
    let original = Arc::clone(image.aggregates().get(aggregate).unwrap());
    assert!(!original.source_complete);
    let construction = owner.construction_for_image(image).unwrap();
    let records = construction.record_scope().unwrap();
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("namespace must initially be pending");
    };
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("content must remain pending");
    };
    let selected = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    set_field_type(&mut draft, 1, s64);
    draft.source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("{}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("completed source content");
    };
    assert!(content.proves_aggregate_transition(&original));
    assert!(!content.proves_aggregate_transition(&Arc::new(original.as_ref().clone())));
    let completed = construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(&completed, content.definition()));
    assert_eq!(
        completed.field_member_at(1).unwrap().unwrap().ty(),
        Some(s64)
    );
}

#[test]
fn namespace_similarity_cannot_replace_a_completed_capture_with_different_content() {
    let owner = SemanticStoreOwner::new();
    let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let s64 = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Captured_Frozen", 64346, &[("value", s32)]);
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(image).unwrap();
    let records = construction.record_scope().unwrap();
    let original = records.aggregate_record(aggregate).unwrap();
    let Some(SourceNamespaceRead::Pending(namespace_pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("captured namespace has no issued product yet");
    };
    // Independent corruption control: normal publication refuses this edit.
    // Admission must still reject a structurally similar completed allocation.
    let mut changed = original.as_ref().clone();
    let member = changed.template_fields().unwrap().members()[0].identity;
    changed.set_template_field_type(member, s64).unwrap();
    owner.aggregates_mut().restore(aggregate, Arc::new(changed));
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    construction
        .prepare_source_namespace(&records, &namespace_pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("content has not been admitted");
    };
    let selected = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("{}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("completed source content");
    };
    assert!(!content.proves_aggregate_transition(&original));
    assert!(matches!(
        construction.prepare_source_content(&records, &pending, &content),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    assert!(Arc::ptr_eq(
        &records.aggregate_record(aggregate).unwrap(),
        &original
    ));
    assert_eq!(
        original.field_member_at(0).unwrap().unwrap().ty(),
        Some(s32)
    );
}

#[test]
fn completed_root_refuses_mutable_access_without_changing_its_identity() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _) = source_aggregate(&owner, "Frozen", 64157, &[]);
    let original = owner.records().aggregate_record(aggregate).unwrap();
    let revision = owner.aggregates().revision();
    let mut aggregates = owner.aggregates_mut();
    let writer_line = line!() + 1;
    let error = aggregates.get_mut(aggregate).unwrap_err();
    assert!(matches!(
        error,
        AggregateWriteError::Internal { aggregate: id, writer }
            if id == aggregate && writer.file() == file!() && writer.line() == writer_line
    ));
    assert!(Arc::ptr_eq(aggregates.get(aggregate).unwrap(), &original));
    assert_eq!(aggregates.revision(), revision);
}

#[test]
fn completed_root_refuses_a_namespace_readiness_reset() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _) = source_aggregate(&owner, "Frozen", 64158, &[]);
    let records = owner.records();
    let selected = records.input_receipt();
    let original = records.aggregate_record(aggregate).unwrap();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    draft.source_complete = false;
    let Err(refusal) = owner.prepare_source_namespace(draft, &selected) else {
        panic!("a completed root cannot lose readiness");
    };
    assert!(matches!(
        refusal.reason,
        SourceMemberPublicationError::Storage(ref storage) if matches!(storage.as_ref(), AggregateWriteError::Internal { aggregate: id, .. } if *id == aggregate)
    ));
    assert!(Arc::ptr_eq(
        owner
            .records()
            .aggregate_record(aggregate)
            .as_ref()
            .unwrap(),
        &original
    ));
}

fn set_field_semantics(
    draft: &mut AggregateWriteDraft,
    ty: TypeId,
    initialization: FieldInitializationSpec,
) {
    let mut fields = MemberProductBuilder::new();
    for mut member in draft
        .definition()
        .template_fields()
        .unwrap()
        .members()
        .iter()
        .cloned()
    {
        member.payload.ty = FieldTypeSpec::Known(ty);
        member.payload.initialization = initialization;
        fields.push(member).unwrap();
    }
    draft.definition_mut().set_template_fields(fields.finish());
}

fn republish_equal_source_record(owner: &SemanticStoreOwner, aggregate: AggregateId) {
    let original = owner.records().aggregate_record(aggregate).unwrap();
    owner
        .aggregates_mut()
        .restore(aggregate, Arc::new(original.as_ref().clone()));
}

#[test]
fn namespace_selection_cannot_replace_exact_captured_content() {
    use crate::aggregates::SelectedAggregateRecord;

    let owner = SemanticStoreOwner::new();
    let integer = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let floating = owner.intern_type(Type::Primitive(PrimitiveType::F64));
    let default = owner.intern_constant(ConstantValue::Integer(37.into()));
    let (aggregate, _) =
        source_aggregate(&owner, "Captured_Namespace", 64270, &[("value", integer)]);
    let original = owner.records().aggregate_record(aggregate).unwrap();
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    let source = Arc::new(owner.snapshot());
    let mut changed_type = original.as_ref().clone();
    let member = changed_type.template_fields().unwrap().members()[0].identity;
    changed_type
        .set_template_field_type(member, floating)
        .unwrap();
    let mut changed_default = original.as_ref().clone();
    let mut fields = MemberProductBuilder::new();
    for mut field in changed_default.template_fields().unwrap().iter().cloned() {
        field.payload.initialization = FieldInitializationSpec::DeclaredDefault(default);
        fields.push(field).unwrap();
    }
    changed_default.set_template_fields(fields.finish());
    for (label, replacement) in [
        (
            "unissued equal allocation",
            Arc::new(original.as_ref().clone()),
        ),
        ("different field type", Arc::new(changed_type)),
        ("different field default", Arc::new(changed_default)),
    ] {
        assert!(same_namespace(&original, &replacement), "{label}");
        let mut nominal_namespace = namespace.clone();
        nominal_namespace.publication = Arc::new(SourceNamespacePublication {
            claim: namespace.publication.claim,
            predecessor: Arc::clone(&namespace.publication.predecessor),
            definition: Arc::clone(&replacement),
            commit_revision: namespace.publication.commit_revision.clone(),
        });
        let mut nominal = owner.records().input_receipt();
        nominal.source_members.insert(
            SourceReadKey::Namespace(aggregate),
            SourceRead::Namespace(SourceMemberNamespaceRead {
                namespace: nominal_namespace,
                source: Arc::clone(&source),
            }),
        );
        assert!(
            project_test_aggregate_records(&owner, &nominal)
                .unwrap()
                .is_empty(),
            "{label}: namespace discovery cannot supply captured content"
        );
        let mut captured = owner.records().input_receipt();
        captured.aggregates.push((aggregate, Arc::clone(&original)));
        for namespace_first in [false, true] {
            let (mut first, second) = if namespace_first {
                (nominal.clone(), &captured)
            } else {
                (captured.clone(), &nominal)
            };
            first.merge_selected(second).unwrap();
            let selected = project_test_aggregate_records(&owner, &first).unwrap();
            assert!(
                Arc::ptr_eq(selected[&aggregate].definition(), &original),
                "{label}, namespace_first={namespace_first}"
            );
            let (retained, incoming) = if namespace_first {
                (Arc::clone(&original), Arc::clone(&replacement))
            } else {
                (Arc::clone(&replacement), Arc::clone(&original))
            };
            let mut selected = BTreeMap::from([(
                aggregate,
                SelectedAggregateRecord::Pinned(Arc::clone(&retained)),
            )]);
            assert!(matches!(
                insert_selected_aggregate_record(
                    &mut selected,
                    aggregate,
                    SelectedAggregateRecord::Image(incoming),
                ),
                Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
            ));
            assert!(Arc::ptr_eq(selected[&aggregate].definition(), &retained));
        }
    }
}

#[test]
fn namespace_read_accepts_resolved_source_placement() {
    let owner = SemanticStoreOwner::new();
    let integer = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let authored = crate::SourceAggregateLayout {
        range: TextRange::new(10, 20),
        value_range: None,
        anchor: None,
        anchor_declaration: None,
        overlay: false,
    };
    let (aggregate, _) = source_layout_aggregate(&owner, "Resolved_Placement_Read", 64273, &[(
        "value",
        integer,
        AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Authored(authored.clone()),
        },
    )]);
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    let member = namespace.definition().template_fields().unwrap().members()[0].identity;
    let source_namespace = SourceMemberNamespaceRead {
        namespace: namespace.clone(),
        source: Arc::new(owner.snapshot()),
    };
    let namespace_read = SourceRead::Namespace(source_namespace.clone());
    let member_read = SourceRead::Member(ResolvedSourceMember {
        namespace: source_namespace,
        member,
        ty: integer,
        origin: SourceMemberOrigin::Namespace,
    });
    let selected = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    set_field_layout(&mut draft, "value", AggregateMemberLayout {
        alignment: None,
        placement: crate::AggregateMemberPlacement::ResolvedSource {
            authored: authored.clone(),
            path: AggregateMemberPath::direct(0),
        },
    });
    draft.source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("prepare placement: {:?}", refusal.reason));
    publish(&owner, prepared);

    let state = owner.state.stores.lock().unwrap();
    let namespace_result = namespace_read.authenticate_live(&state, owner.owner_id());
    let member_result = member_read.authenticate_live(&state, owner.owner_id());
    assert!(
        namespace_result.is_ok(),
        "a layout-resolved source namespace succeeds its authored read: {namespace_result:?}"
    );
    assert!(
        member_result.is_ok(),
        "a layout-resolved source member succeeds its authored read: {member_result:?}"
    );
    drop(state);
    let mut foreign = owner
        .records()
        .aggregate_record(aggregate)
        .unwrap()
        .as_ref()
        .clone();
    let mut fields = MemberProductBuilder::new();
    for mut member in foreign.template_fields().unwrap().iter().cloned() {
        member.payload.layout.placement = crate::AggregateMemberPlacement::ResolvedSource {
            authored: authored.clone(),
            path: AggregateMemberPath::direct(1),
        };
        fields.push(member).unwrap();
    }
    foreign.set_template_fields(fields.finish());
    owner.aggregates_mut().restore(aggregate, Arc::new(foreign));
    let state = owner.state.stores.lock().unwrap();
    assert!(
        namespace_read
            .authenticate_live(&state, owner.owner_id())
            .is_err()
    );
    assert!(
        member_read
            .authenticate_live(&state, owner.owner_id())
            .is_err()
    );
}

#[test]
fn captured_dependency_requires_the_exact_content_allocation() {
    use crate::aggregates::{AggregateFinalizationInputs, SelectedAggregateRecord};

    let owner = SemanticStoreOwner::new();
    let integer = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let floating = owner.intern_type(Type::Primitive(PrimitiveType::F64));
    let default = owner.intern_constant(ConstantValue::Integer(53.into()));
    let (dependency, dependency_type) =
        source_aggregate(&owner, "Namespace_Dependency", 64271, &[("value", integer)]);
    let (dependent, _) = source_aggregate(&owner, "Namespace_Consumer", 64272, &[(
        "dependency",
        dependency_type,
    )]);
    let image = owner.snapshot();
    let original = image.aggregates().get(dependency).unwrap();
    let inputs = AggregateFinalizationInputs::capture_definition(
        image.aggregates().get(dependent).unwrap(),
        &BTreeMap::new(),
        image.aggregates(),
        image.types(),
        image.constants(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&inputs.aggregates[&dependency], original));
    let mut changed_type = original.as_ref().clone();
    let member = changed_type.template_fields().unwrap().members()[0].identity;
    changed_type
        .set_template_field_type(member, floating)
        .unwrap();
    let mut changed_default = original.as_ref().clone();
    let mut fields = MemberProductBuilder::new();
    for mut field in changed_default.template_fields().unwrap().iter().cloned() {
        field.payload.initialization = FieldInitializationSpec::DeclaredDefault(default);
        fields.push(field).unwrap();
    }
    changed_default.set_template_fields(fields.finish());
    for (label, selected) in [
        ("exact issuer", Arc::clone(original)),
        (
            "unissued equal allocation",
            Arc::new(original.as_ref().clone()),
        ),
        ("different field type", Arc::new(changed_type)),
        ("different field default", Arc::new(changed_default)),
    ] {
        assert!(same_namespace(original, &selected), "{label}");
        let result = inputs.authenticate_with_selected_aggregates(
            image.aggregates(),
            image.types(),
            image.constants(),
            &BTreeMap::from([(dependency, SelectedAggregateRecord::Pinned(selected))]),
        );
        if label == "exact issuer" {
            result.expect("the original namespace allocation authenticates");
        } else {
            assert!(
                matches!(
                    result,
                    Err(crate::AggregateFinalizationInputReason::SelectedAggregateChanged(id))
                        if id == dependency
                ),
                "{label}"
            );
        }
    }
}

pub(super) fn completed_source_enum(owner: &SemanticStoreOwner) -> AggregateId {
    let underlying = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "Mode".into(),
            source_fingerprint: 64260,
        })
        .unwrap();
    let aggregate = draft.id();
    draft.set_source(AggregateSourceId::new(64260, TextRange::new(0, 60)));
    draft.underlying = Some(underlying);
    complete_empty_member_products(draft.definition_mut());
    draft.enum_members = crate::EnumMemberPublication::Pending;
    draft.publish(owner.records().input_receipt()).unwrap();

    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("enum content request");
    };
    let value = owner.intern_constant(crate::ConstantValue::Integer(17.into()));
    let enum_source = records.aggregate_record(aggregate).unwrap().source.unwrap();
    let members = crate::EnumMemberPublication::complete({
        let mut members = crate::EnumMemberBuilder::new();
        members
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source: enum_source,
                    range: TextRange::new(10, 15),
                    ordinal: 0,
                },
                "FIRST".into(),
                crate::EnumValue { value },
            ))
            .unwrap();
        members
    });
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    draft.enum_members = members;
    draft.source_complete = true;
    let prepared = owner
        .prepare_closed_source_members(draft, &records.input_receipt())
        .unwrap_or_else(|refusal| panic!("closed enum: {:?}", refusal.reason));
    let SourceMemberPublication::ClosedMembers(content) = publish(owner, prepared) else {
        panic!("closed enum content");
    };
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    aggregate
}

fn publish_content(
    owner: &SemanticStoreOwner,
    construction: &SemanticConstruction<'_>,
    records: &SemanticRecords<'_>,
    aggregate: AggregateId,
) -> (PendingSourceContentRead, PublishedSourceMembers) {
    publish_content_using(owner, construction, records, aggregate, || {
        owner.records().input_receipt()
    })
}

#[test]
fn sparse_abi_content_index_tracks_unique_committed_issuers() {
    let owner = SemanticStoreOwner::new();
    let kind = AggregateKind::Struct;
    let name = "Any_Struct";
    let make = |abi: bool, revision| {
        let mut draft = owner
            .reserve_aggregate(AggregateKey {
                kind,
                qualified_name: name.into(),
                source_fingerprint: 0,
            })
            .unwrap();
        let id = draft.id();
        let range = TextRange::new(0, 80);
        draft.set_source(if abi {
            AggregateSourceId::compiler_abi(revision, range, kind, name)
        } else {
            AggregateSourceId::new(revision, range)
        });
        complete_empty_member_products(draft.definition_mut());
        draft.source_complete = true;
        draft.publish(owner.records().input_receipt()).unwrap();
        owner.intern_type(Type::Aggregate {
            definition: id,
            arguments: vec![],
        });
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        publish_content(&owner, &construction, &construction.records(), id).1
    };
    let mut facets = MemberFacets::default();
    let add = |facets: &mut MemberFacets, content: &PublishedSourceMembers| {
        facets
            .retain_source_body_facets(content.namespace().clone(), content.clone())
            .unwrap()
    };
    let user = make(false, 1);
    add(&mut facets, &user);
    assert_eq!(facets.compiler_abi_content(kind, name), None);
    let first = make(true, 2);
    add(&mut facets, &first);
    assert_eq!(
        facets.compiler_abi_content(kind, name),
        Some(first.aggregate_id())
    );
    assert_eq!(facets.compiler_abi_content(kind, "Allocator"), None);
    let snapshot = facets.clone();
    let second = make(true, 3);
    add(&mut facets, &second);
    assert_eq!(facets.compiler_abi_content(kind, name), None);
    assert_eq!(
        snapshot.compiler_abi_content(kind, name),
        Some(first.aggregate_id())
    );
}

#[test]
fn frozen_composition_keeps_nested_lexical_content_but_refuses_a_direct_read() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (context, ty) = source_aggregate(&owner, "Context", 64310, &[("value", number)]);
    let (carrier, _) = source_aggregate(&owner, "Carrier", 64311, &[("context", ty)]);
    let issued = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let lexical_records = issued.record_scope().unwrap();
    let (pending, lexical) = publish_content(&owner, &issued, &lexical_records, context);
    issued
        .prepare_source_content(&lexical_records, &pending, &lexical)
        .unwrap()
        .commit();
    let lexical_receipt = lexical_records.input_receipt();
    assert!(lexical_receipt.contains_source_content(context));
    let carrier_records = issued.record_scope().unwrap();
    let (_, carrier_content) =
        publish_content_using(&owner, &issued, &carrier_records, carrier, || {
            lexical_receipt.clone()
        });
    assert!(
        carrier_content
            .selected_inputs()
            .contains_source_content(context)
    );

    let image = Arc::new(owner.snapshot());
    let source = super::super::SelectedMemberShape::from_source_publication(
        &owner,
        ty,
        Arc::clone(lexical.definition()),
        &owner.records().selected_values([ty, number], []).unwrap(),
    )
    .unwrap();
    let shape = owner
        .compose_member_shape(&source)
        .unwrap()
        .finish([])
        .unwrap();
    // Before defaults complete, the physical Shape and its lexical Content
    // coexist without either pretending to be a completed frame record.
    let early = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let mut early_receipt = early.admit_selected_member_shape(&shape).unwrap();
    let lexical_key = SourceReadKey::Content(context);
    early_receipt.source_members.insert(
        lexical_key,
        lexical_receipt
            .source_members
            .get(&lexical_key)
            .unwrap()
            .clone(),
    );
    let early = early.freeze_selected(&early_receipt).unwrap();
    assert!(early.aggregate_pins.get(&context).is_none());
    assert!(early.aggregate_pins.source.contains_key(&lexical_key));
    assert!(
        early
            .aggregate_pins
            .source
            .contains_key(&SourceReadKey::SelectedShape(context))
    );
    let shape_read = shape.read_receipt();
    let lexical_shape_read = source.read_receipt();
    let independent = owner
        .compose_member_shape(&source)
        .unwrap()
        .finish([])
        .unwrap();
    let independent_read = independent.read_receipt();
    assert!(!Arc::ptr_eq(shape.definition(), independent.definition()));
    assert!(!lexical.closes_shape(&shape));
    assert!(shape.retains_lexical_content(&lexical));
    let check = |pins: &AggregateReadPins, incoming: &SemanticInputReceipt| {
        require_frozen_content(pins, &image, incoming.source_members.values(), |_| false)
    };
    check(&early.aggregate_pins, &shape_read).unwrap();
    for refused in [&lexical_shape_read, &independent_read] {
        assert!(matches!(check(&early.aggregate_pins, refused),
            Err(SemanticInputError::ChangedAggregate(id)) if id == context));
    }
    let lexical_only = issued.freeze_selected(&lexical_receipt).unwrap();
    assert!(matches!(check(&lexical_only.aggregate_pins, &shape_read),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context));

    let mut definition = shape.definition().as_ref().clone();
    definition.source_complete = true;
    let completed = std::cell::OnceCell::new();
    owner
        .publish_composed_members(
            &shape,
            Arc::new(definition),
            || Ok::<_, ()>(()),
            |proof, _| completed.set(proof).unwrap(),
        )
        .unwrap();
    let completed = completed.get().unwrap();

    let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    construction.admit_selected_member_shape(&shape).unwrap();
    construction.admit_completed_composition(completed).unwrap();
    let records = construction.records();
    let record = records.aggregate_record(context).unwrap();
    assert!(Arc::ptr_eq(completed.definition(), &record));
    let original = records.input_receipt();
    let frozen = construction.freeze_selected(&original).unwrap();
    assert!(
        matches!(frozen.extend_selected(&owner, &original, [], [&lexical_receipt]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context)
    );

    let key = SourceReadKey::Content(context);
    let mut both = original.clone();
    both.source_members.insert(
        key,
        lexical_receipt.source_members.get(&key).unwrap().clone(),
    );
    let body = construction.freeze_selected(&both).unwrap();
    assert!(
        body.aggregate_pins
            .get(&context)
            .is_some_and(|pin| Arc::ptr_eq(pin, &record))
    );
    assert!(matches!(check(&body.aggregate_pins, &shape_read),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context));
    let projected = both
        .selected_whole_aggregate_records(&body.image_records())
        .unwrap()
        .collect::<Vec<_>>();
    assert!(
        projected
            .iter()
            .any(|candidate| Arc::ptr_eq(candidate, &record))
    );
    assert!(
        !projected
            .iter()
            .any(|candidate| Arc::ptr_eq(candidate, lexical.definition()))
    );
    assert!(both.contains_source_content(context));
    // Even an otherwise identical publication is not the retained token.
    let mut unrelated = both.clone();
    unrelated.source_members.insert(
        key,
        SourceRead::Content(SourceContentReadReceipt {
            publication: PublishedSourceMembers(Arc::new(lexical.0.as_ref().clone())),
        }),
    );
    assert!(
        matches!(unrelated.selected_whole_aggregate_records(&body.image_records()), Err(SemanticInputError::ChangedAggregate(id)) if id == context)
    );
    assert!(
        !shape
            .read_receipt()
            .selected_whole_aggregate_records(&body.image_records())
            .unwrap()
            .any(|candidate| candidate.id == context)
    );
    assert!(
        matches!(both.selected_whole_aggregate_records(&issued.fork_for_image().unwrap().seal().unwrap().image_records()), Err(SemanticInputError::ChangedAggregate(id)) if id == context)
    );

    let transferred = construction
        .prepare_initializer_transfer(&records, [(&lexical_receipt, true)])
        .unwrap();
    assert!(!transferred.receipt().contains_source_content(context));
    assert!(lexical_receipt.contains_source_content(context));
    let result = transferred.freeze_selected(transferred.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(context).unwrap(),
        &record
    ));
    drop(transferred);
    assert!(matches!(
        construction.prepare_initializer_transfer(&records, [(&lexical_receipt, true), (&lexical_receipt, false)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context
    ));

    // The receiver can inherit the completed record from its immutable image
    // without reading or pinning that aggregate in the publishing operation.
    let inherited = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let SemanticConstructionBacking::Image {
        source,
        member_facets,
        ..
    } = &inherited.backing
    else {
        panic!("image-backed receiver");
    };
    assert!(Arc::ptr_eq(
        source.aggregates().get(context).unwrap(),
        completed.definition()
    ));
    member_facets
        .lock()
        .unwrap()
        .insert_completed_composition(completed.clone());
    let member_records = inherited.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &member_records.aggregate_record(context).unwrap(),
        completed.definition()
    ));
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let member = crate::MemberPath::select(&member_records, ty, "value", origin, None)
        .expect("completed selection must not request a second namespace")
        .expect("selected source field");
    assert_eq!(member.target_type(&member_records, None).unwrap(), number);
    let mut lexical_pin = lexical_receipt.clone();
    assert!(!lexical_pin.aggregates.iter().any(|(id, _)| *id == context));
    lexical_pin
        .aggregates
        .push((context, Arc::clone(lexical.definition())));
    lexical_pin.aggregates.sort_by_key(|(id, _)| *id);
    let scope = inherited.record_scope().unwrap();
    assert!(
        !scope
            .input_receipt()
            .aggregates
            .iter()
            .any(|(id, _)| *id == context)
    );
    let transferred = inherited
        .prepare_initializer_transfer(&scope, [(&lexical_pin, true)])
        .unwrap();
    let result = transferred.freeze_selected(transferred.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(context).unwrap(),
        completed.definition()
    ));
    drop(transferred);
    assert!(
        !scope
            .input_receipt()
            .aggregates
            .iter()
            .any(|(id, _)| *id == context)
    );
    assert!(matches!(
        inherited.prepare_initializer_transfer(&scope, [(&lexical_pin, true), (&lexical_pin, false)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context
    ));

    // Publication resumes the producer's exact lexical observation, while
    // the resulting value is sealed in a separate completed-layout image.
    scope.aggregates.lock().unwrap().source = lexical_receipt.source_members.clone();
    let lexical_scope = scope.input_receipt();
    let transferred = inherited
        .prepare_initializer_transfer(&scope, [(&lexical_pin, true)])
        .unwrap();
    let result = transferred.freeze_selected(transferred.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(context).unwrap(),
        completed.definition()
    ));
    drop(transferred);
    assert!(scope.input_receipt().same_inputs(&lexical_scope));
    assert!(matches!(
        inherited.prepare_initializer_transfer(&scope, [(&lexical_pin, true), (&lexical_pin, false)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context
    ));

    // Lowering can bring back the producer's exact lexical read alongside
    // the whole completed layout already retained by the receiver.
    scope
        .aggregates
        .lock()
        .unwrap()
        .insert(context, Arc::clone(completed.definition()));
    member_facets
        .lock()
        .unwrap()
        .retain_source_body_facets(lexical.namespace().clone(), lexical.clone())
        .unwrap();
    let baseline_pair = scope.input_receipt();
    baseline_pair
        .source_members
        .get(&key)
        .unwrap()
        .authenticate_image(source, &member_facets.lock().unwrap())
        .unwrap();
    let mut composed_pair = scope.input_receipt();
    composed_pair.source_members.insert(
        key,
        lexical_receipt.source_members.get(&key).unwrap().clone(),
    );
    assert!(
        composed_pair
            .aggregates
            .iter()
            .any(|(id, pin)| *id == context && Arc::ptr_eq(pin, completed.definition()))
    );
    let transferred = inherited
        .prepare_initializer_transfer(&scope, [(&composed_pair, true)])
        .unwrap();
    assert!(!transferred.receipt().source_members.contains_key(&key));
    let result = transferred.freeze_selected(transferred.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(context).unwrap(),
        completed.definition()
    ));
    drop(transferred);
    // The returned slot also carries the exact composed Shape, which is not
    // the lexical Shape closed by the retained Content above.
    member_facets
        .lock()
        .unwrap()
        .insert_selected_shape(shape.clone());
    let mut with_shape = composed_pair.clone();
    let shape_key = SourceReadKey::SelectedShape(context);
    with_shape
        .source_members
        .insert(shape_key, SourceRead::SelectedShape(shape.clone()));
    with_shape
        .source_members
        .get(&shape_key)
        .unwrap()
        .authenticate_image(source, &member_facets.lock().unwrap())
        .unwrap();
    let transferred = inherited
        .prepare_initializer_transfer(&scope, [(&with_shape, true)])
        .unwrap();
    assert!(
        !transferred
            .receipt()
            .source_members
            .contains_key(&shape_key)
    );
    let transferred_image = transferred.freeze_selected(transferred.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &transferred_image
            .image_records()
            .aggregate_record(context)
            .unwrap(),
        completed.definition()
    ));
    drop(transferred);
    assert!(scope.input_receipt().same_inputs(&baseline_pair));
    assert!(
        matches!(inherited.prepare_initializer_transfer(&scope, [(&with_shape, false)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context)
    );
    let without_content = inherited.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &without_content.aggregate_record(context).unwrap(),
        completed.definition()
    ));
    assert!(
        !without_content
            .input_receipt()
            .contains_source_content(context)
    );
    assert!(
        matches!(inherited.prepare_initializer_transfer(&without_content, [(&with_shape, true)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context)
    );
    // Image-backed observation elides the duplicate whole pin in the reader's
    // exported receipt, but the publishing scope still owns the allocation.
    without_content
        .record_image_aggregate(source, Arc::clone(completed.definition()))
        .unwrap();
    let encoded_reader = without_content.input_receipt();
    assert!(!encoded_reader.pins_aggregate(completed.definition()));
    assert!(
        encoded_reader
            .source_members
            .contains_key(&SourceReadKey::ImageAggregate(context))
    );
    let mut result_slot = with_shape.clone();
    result_slot.source_members.remove(&key);
    assert!(result_slot.pins_aggregate(completed.definition()));
    let admitted = inherited
        .prepare_initializer_transfer(&without_content, [(&result_slot, true)])
        .unwrap();
    let result = admitted.freeze_selected(admitted.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(context).unwrap(),
        completed.definition()
    ));
    drop(admitted);
    assert!(without_content.input_receipt().same_inputs(&encoded_reader));
    assert!(
        matches!(inherited.prepare_initializer_transfer(&without_content, [(&result_slot, false)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context)
    );
    scope.aggregates.lock().unwrap().remove(&context);

    let mut independent = lexical_scope.clone();
    independent.source_members.insert(
        key,
        SourceRead::Content(SourceContentReadReceipt {
            publication: PublishedSourceMembers(Arc::new(lexical.0.as_ref().clone())),
        }),
    );
    scope.aggregates.lock().unwrap().source = independent.source_members.clone();
    assert!(matches!(
        inherited.prepare_initializer_transfer(&scope, [(&lexical_pin, true)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == context
    ));
    assert!(scope.input_receipt().same_inputs(&independent));

    let carrier_reader = construction.record_scope().unwrap();
    carrier_reader
        .record_published_source_content(carrier_content.clone())
        .unwrap();
    let nested = carrier_reader.input_receipt();
    assert!(!nested.contains_source_content(context));
    let (result, inputs) = frozen
        .extend_selected(&owner, &original, [], [&nested])
        .unwrap();
    assert!(!inputs.contains_source_content(context));
    assert!(inputs.contains_source_content(carrier));
    assert!(
        carrier_content
            .selected_inputs()
            .contains_source_content(context)
    );
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(context).unwrap(),
        &record
    ));
}

#[test]
fn selected_content_joins_an_earlier_image_with_its_original_values() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Selected", 64310, &[("value", number)]);
    let captured_constant = owner.intern_constant(ConstantValue::Integer(37.into()));
    let image = Arc::new(owner.snapshot());
    assert!(image.aggregates().source_content(aggregate).is_none());
    let producer = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = producer.record_scope().unwrap();
    let late_type = owner.intern_type(Type::FixedArray {
        element: number,
        length: 13,
    });
    let late_constant = owner.intern_constant(ConstantValue::Integer(73.into()));
    let (pending, content) = publish_content_using(&owner, &producer, &records, aggregate, || {
        owner
            .records()
            .selected_values([late_type], [late_constant])
            .unwrap()
    });
    producer
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    assert!(Arc::ptr_eq(
        image.aggregates().get(aggregate).unwrap(),
        content.definition()
    ));
    drop(records);
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    for construction in [&producer, &receiver] {
        let admission = construction.prepare_selected_values(&selected).unwrap();
        let execution = admission.freeze_selected(admission.receipt()).unwrap();
        assert!(Arc::ptr_eq(&execution.source, &image));
        let records = execution.image_records();
        assert_eq!(
            records.constant_record(captured_constant).as_deref(),
            Some(&ConstantValue::Integer(37.into()))
        );
        let definition = records.aggregate_record(aggregate).unwrap();
        assert_eq!(
            definition
                .field_member_named("value")
                .unwrap()
                .unwrap()
                .ty(),
            Some(number)
        );
        assert_eq!(
            records.type_record(number).as_deref(),
            Some(&Type::Primitive(PrimitiveType::S64))
        );
        assert_eq!(
            records.constant_record(late_constant).as_deref(),
            Some(&ConstantValue::Integer(73.into()))
        );
        assert_eq!(
            records.type_record(late_type).as_deref(),
            Some(&Type::FixedArray {
                element: number,
                length: 13
            })
        );
        assert!(
            execution
                .member_facets
                .source_content(aggregate)
                .unwrap()
                .same_publication(&content)
        );
        admission.commit();
    }
}

#[test]
fn selected_content_joins_a_root_issued_after_the_original_image() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let original_constant = owner.intern_constant(ConstantValue::Integer(37.into()));
    let image = Arc::new(owner.snapshot());
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let original = receiver
        .records()
        .selected_values([number], [original_constant])
        .unwrap();
    let late_type = owner.intern_type(Type::FixedArray {
        element: number,
        length: 13,
    });
    let late_constant = owner.intern_constant(ConstantValue::Integer(73.into()));
    let (aggregate, root) =
        source_aggregate(&owner, "Late_Selected", 64320, &[("value", late_type)]);
    let unrelated = owner.intern_constant(ConstantValue::Integer(91.into()));
    assert!(image.aggregates().get(aggregate).is_none());
    let before = receiver.freeze_selected(&original).unwrap();
    assert!(
        matches!(before.project_value_data(&owner, &original, [root], []), Err(SemanticInputError::MissingAggregate(id)) if id == aggregate)
    );
    let producer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = producer.record_scope().unwrap();
    let (pending, content) = publish_content_using(&owner, &producer, &records, aggregate, || {
        owner
            .records()
            .selected_values([late_type], [late_constant])
            .unwrap()
    });
    producer
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    for _ in 0..2 {
        let admission = receiver
            .prepare_selected_receipts([&original, &selected, &selected])
            .unwrap();
        let execution = admission.freeze_selected(admission.receipt()).unwrap();
        assert!(Arc::ptr_eq(&execution.source, &image));
        assert!(
            execution
                .image_records()
                .constant_record(unrelated)
                .is_none()
        );
        assert!(
            execution
                .member_facets
                .source_content(aggregate)
                .unwrap()
                .same_publication(&content)
        );
        let receipt = admission.commit();
        let frozen = execution
            .image_records()
            .selected_stores(
                receipt.type_ids(),
                receipt.constant_ids(),
                receipt.aggregates.iter().map(|(id, _)| *id),
            )
            .unwrap();
        let mut builder = frozen.builder();
        let derived = builder.construction();
        derived
            .authenticate_derived_receipt(&receipt)
            .expect("derived image retains admitted source-member authority");
        let data = execution
            .project_value_data(&owner, &receipt, [root], [original_constant])
            .unwrap();
        assert_eq!(
            data.records().constant_record(original_constant).as_deref(),
            Some(&ConstantValue::Integer(37.into()))
        );
        assert_eq!(
            data.records().constant_record(late_constant).as_deref(),
            Some(&ConstantValue::Integer(73.into()))
        );
        assert_eq!(
            data.records().type_record(late_type).as_deref(),
            Some(&Type::FixedArray {
                element: number,
                length: 13
            })
        );
        assert!(Arc::ptr_eq(
            &data.records().aggregate_record(aggregate).unwrap(),
            content.definition()
        ));
    }
}

#[test]
fn code_schema_classification_preserves_fresh_namespace_admission() {
    let owner = SemanticStoreOwner::new();
    let field_type = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let (ordinary, ordinary_ty, _) = source_record_named(&owner, "Code_Node", 64151, [
        ("first", field_type),
        ("second", field_type),
    ]);
    let mut schema = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Code_Node".into(),
            source_fingerprint: 64152,
        })
        .unwrap();
    let canonical = schema.id();
    let published_source = AggregateSourceId::compiler_abi(
        64152,
        TextRange::new(0, 9),
        AggregateKind::Struct,
        "Code_Node",
    );
    schema.set_source(published_source);
    schema.publish(owner.records().input_receipt()).unwrap();
    let source = Arc::new(owner.snapshot());
    let incomplete = source.aggregates().get(ordinary).unwrap();
    assert!(!incomplete.source_complete);
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let records = construction.record_scope().unwrap();
    assert_eq!(records.code_node_schema(ordinary), (false, None));
    assert_eq!(records.code_node_schema(canonical), (true, None));
    let retained = records.input_receipt();
    assert_eq!(retained.nominal_aggregates.len(), 2);
    assert!(retained.aggregates.is_empty());
    assert!(retained.source_members.values().next().is_none());

    let inputs = owner.records().input_receipt();
    let draft = owner.edit_source_members(ordinary, &inputs).unwrap();
    let namespace = draft
        .selected_member_namespace(ordinary_ty, &inputs)
        .unwrap();
    assert!(Arc::ptr_eq(incomplete, namespace.definition()));
    let incoming = namespace.read_receipt();

    // Explicitly observe the whole shell as the negative control. The
    // finalized reader no longer authorizes that read while Content is pending.
    let whole_reader = construction.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        incomplete,
        &whole_reader.aggregate_record(ordinary).unwrap(),
    ));
    assert!(matches!(
        construction.prepare_scoped_receipts(&whole_reader, &whole_reader.input_receipt(), [&incoming]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == ordinary
    ));
    let admitted = construction
        .prepare_scoped_receipts(&records, &retained, [&incoming])
        .unwrap()
        .commit();
    assert!(admitted.observes_selected_member_namespace(&namespace));
    assert!(!admitted.contains_source_content(ordinary));
}

#[test]
fn earlier_issued_namespace_joins_a_later_completed_root() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, aggregate_type, member) = source_record(&owner);
    let producer_image = Arc::new(owner.snapshot());
    let producer = owner
        .construction_for_image(Arc::clone(&producer_image))
        .unwrap();
    let records = producer.record_scope().unwrap();
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("expected a pending original Namespace");
    };
    let inputs = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, &inputs)
        .unwrap_or_else(|refusal| panic!("namespace: {:?}", refusal.reason));
    let original = prepared.selected_member_namespace(aggregate_type).unwrap();
    let another_read = prepared.selected_member_namespace(aggregate_type).unwrap();
    assert!(original.same_selection(&another_read));
    assert!(!original.same_read(&another_read));
    let SourceMemberPublication::Namespace(namespace) = publish(&owner, prepared) else {
        panic!("original Namespace publication");
    };
    producer
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    assert!(!namespace.definition().source_complete);
    let selected = records.input_receipt();

    let ty = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let live = owner.records();
    live.type_record(ty).unwrap();
    let inputs = live.input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    let wrong_writer = draft
        .selected_member_namespace(aggregate_type, &inputs)
        .unwrap();
    assert!(Arc::ptr_eq(
        original.definition(),
        wrong_writer.definition()
    ));
    assert!(!original.same_selection(&wrong_writer));
    draft
        .definition_mut()
        .set_template_field_type(member, ty)
        .unwrap();
    let prepared = owner
        .prepare_source_member_slot(draft, &namespace, member, &inputs)
        .unwrap_or_else(|refusal| panic!("member publication: {:?}", refusal.reason));
    let SourceMemberPublication::Slot(slot) = publish(&owner, prepared) else {
        panic!("member publication");
    };
    let inputs = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    draft.source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("content publication: {:?}", refusal.reason));
    publish(&owner, prepared);
    let receiving_image = Arc::new(owner.snapshot());
    let completed = Arc::clone(receiving_image.aggregates().get(aggregate).unwrap());
    assert!(completed.source_complete);
    let lexical = owner
        .construction_for_image(Arc::clone(&receiving_image))
        .unwrap();
    assert!(matches!(
        lexical.admit_selected_member_namespace(&wrong_writer),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == aggregate
    ));
    let admitted = lexical.admit_selected_member_namespace(&original).unwrap();
    assert!(admitted.observes_selected_member_namespace(&original));
    assert!(!admitted.contains_source_content(aggregate));
    assert!(
        !admitted
            .aggregate_ids()
            .any(|selected| selected == aggregate)
    );
    // Executable preparation can replay this earlier lexical read after its
    // record scope has demanded and pinned the completed physical Content.
    let execution = lexical.records();
    assert!(matches!(
        execution.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, &completed)
    ));
    let mut consumed = execution.input_receipt();
    consumed.merge_selected(&admitted).unwrap();
    // An ordinary scoped transfer cannot use the lexical freeze exception.
    for read in [&original, &wrong_writer] {
        assert!(matches!(
            lexical.prepare_scoped_receipts(&execution, &consumed, [&read.read_receipt()]),
            Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == aggregate
        ));
    }
    let (frozen, joined) = lexical
        .freeze_scoped_receipts(&execution, &consumed, [&original.read_receipt()])
        .unwrap();
    assert!(joined.observes_selected_member_namespace(&original));
    assert!(joined.contains_source_content(aggregate));
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(aggregate).unwrap(),
        &completed
    ));
    assert!(matches!(
        lexical.freeze_scoped_receipts(&execution, &consumed, [&wrong_writer.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == aggregate
    ));
    assert!(matches!(
        lexical.freeze_scoped_receipts(&execution, &consumed, [&another_read.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == aggregate
    ));
    // A published source Namespace receipt is a different facet: retain the
    // separate cold receiver's existing completed-record observation.
    let receiver = owner
        .construction_for_image(Arc::clone(&receiving_image))
        .unwrap();
    assert!(matches!(
        receiver.records().source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, &completed)
    ));
    let admission = receiver.prepare_selected_values(&selected).unwrap();
    let frozen = admission.freeze_selected(admission.receipt()).unwrap();
    let Some(SourceRead::Namespace(read)) = frozen
        .aggregate_pins
        .source
        .get(&SourceReadKey::Namespace(aggregate))
    else {
        panic!("original namespace remains selected");
    };
    assert!(Arc::ptr_eq(&read.source, &receiving_image));
    assert!(read.namespace.same_publication(&namespace));
    assert!(Arc::ptr_eq(
        frozen
            .image_records()
            .aggregate_record(aggregate)
            .as_ref()
            .unwrap(),
        &completed
    ));
    admission.commit();
}

#[test]
fn selected_namespace_joins_a_distinct_image_without_completing_content() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Namespace_Only", 65067, &[("value", number)]);
    let receiving_image = Arc::new(owner.snapshot());
    let receiver = owner
        .construction_for_image(Arc::clone(&receiving_image))
        .unwrap();
    let producer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = producer.record_scope().unwrap();
    let namespace = publish_namespace_from_records(&owner, &producer, &records, aggregate);
    let selected = records.input_receipt();
    let admission = receiver.prepare_selected_values(&selected).unwrap();
    let frozen = admission.freeze_selected(admission.receipt()).unwrap();
    let Some(SourceRead::Namespace(read)) = frozen
        .aggregate_pins
        .source
        .get(&SourceReadKey::Namespace(aggregate))
    else {
        panic!("the selected namespace remains in the receiving image");
    };
    assert!(Arc::ptr_eq(&read.source, &receiving_image));
    assert!(read.namespace.same_publication(&namespace));
    assert!(frozen.member_facets.source_content(aggregate).is_none());
    admission.commit();
    assert!(matches!(
        receiver.records().source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Pending(_))
    ));
}

#[test]
fn selected_content_retains_a_member_from_a_distinct_producer_image() {
    use crate::MemberPathRecords as _;

    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, _) =
        source_aggregate(&owner, "Member_Dependency", 65060, &[("value", number)]);
    let (aggregate, _) = source_aggregate(&owner, "Member_Consumer", 65061, &[]);
    let receiving_image = Arc::new(owner.snapshot());
    let producer_image = Arc::new(owner.snapshot());
    assert!(!Arc::ptr_eq(&receiving_image, &producer_image));
    let receiver = owner
        .construction_for_image(Arc::clone(&receiving_image))
        .unwrap();
    let producer = owner.construction_for_image(producer_image).unwrap();
    let records = producer.record_scope().unwrap();
    publish_namespace_from_records(&owner, &producer, &records, dependency);
    let Some(SourceNamespaceRead::Ready(namespace)) =
        records.source_namespace_read(dependency).unwrap()
    else {
        panic!("the original dependency namespace was admitted");
    };
    let member = namespace.definition().template_fields().unwrap().members()[0].identity;
    let SourceMemberTypeRead::Ready(selected_member) =
        records.source_member_type(&namespace, member).unwrap()
    else {
        panic!("the original dependency member is ready");
    };
    assert_eq!(selected_member.ty(), number);
    let (pending, content) = publish_content_from_records(&owner, &producer, &records, aggregate);
    producer
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    assert!(matches!(
        selected
            .source_members
            .get(&SourceReadKey::Member(dependency, member)),
        Some(SourceRead::Member(_))
    ));
    let admission = receiver
        .prepare_selected_receipts([&selected])
        .expect("a committed Content receipt carries the original Member into the receiving image");
    let frozen = admission.freeze_selected(admission.receipt()).unwrap();
    assert!(Arc::ptr_eq(&frozen.source, &receiving_image));
    drop(admission);
    drop(records);
    drop(producer);
    let frozen_records = frozen.image_records();
    let Some(SourceNamespaceRead::Ready(namespace)) =
        frozen_records.source_namespace_read(dependency).unwrap()
    else {
        panic!("the frozen dependency namespace survives its producer");
    };
    let SourceMemberTypeRead::Ready(member) = frozen_records
        .source_member_type(&namespace, member)
        .unwrap()
    else {
        panic!("the frozen dependency member survives its producer");
    };
    assert_eq!(member.ty(), number);
}

#[test]
fn selected_content_retains_its_namespace_origin_self_member_across_images() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Self_Member", 65065, &[("value", number)]);
    let receiving_image = Arc::new(owner.snapshot());
    let original_root = Arc::clone(receiving_image.aggregates().get(aggregate).unwrap());
    let receiver = owner
        .construction_for_image(Arc::clone(&receiving_image))
        .unwrap();
    let producer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = producer.record_scope().unwrap();
    let namespace = publish_namespace_from_records(&owner, &producer, &records, aggregate);
    let Some(SourceNamespaceRead::Ready(namespace_read)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("original namespace");
    };
    let member = namespace_read
        .definition()
        .template_fields()
        .unwrap()
        .members()[0]
        .identity;
    let SourceMemberTypeRead::Ready(answer) =
        records.source_member_type(&namespace_read, member).unwrap()
    else {
        panic!("self member");
    };
    assert!(matches!(answer.origin, SourceMemberOrigin::Namespace));
    let (pending, content) =
        publish_content_with_namespace(&owner, &records, aggregate, &namespace);
    assert!(Arc::ptr_eq(content.definition(), &original_root));
    producer
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    let admission = receiver.prepare_selected_values(&selected).unwrap();
    let frozen = admission.freeze_selected(admission.receipt()).unwrap();
    let Some(SourceRead::Member(answer)) = frozen
        .aggregate_pins
        .source
        .get(&SourceReadKey::Member(aggregate, member))
    else {
        panic!("original self member must remain selected");
    };
    assert!(matches!(answer.origin, SourceMemberOrigin::Namespace));
    assert!(Arc::ptr_eq(&answer.namespace.source, &receiving_image));
    assert!(answer.namespace.namespace.same_publication(&namespace));
    assert_eq!(answer.ty(), number);
    assert!(Arc::ptr_eq(
        frozen
            .image_records()
            .aggregate_record(aggregate)
            .as_ref()
            .unwrap(),
        &original_root
    ));
    admission.commit();
}

#[test]
fn selected_content_retains_completed_member_helpers_across_images() {
    use crate::MemberPathRecords as _;

    let owner = SemanticStoreOwner::new();
    let (dependency, _, member) = source_record(&owner);
    let (aggregate, _) = source_aggregate(&owner, "Slot_Consumer", 65062, &[]);
    let receiving_image = Arc::new(owner.snapshot());
    let receiver = owner
        .construction_for_image(Arc::clone(&receiving_image))
        .unwrap();
    let producer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = producer.record_scope().unwrap();
    let namespace = publish_namespace_from_records(&owner, &producer, &records, dependency);
    let Some(SourceNamespaceRead::Ready(namespace_read)) =
        records.source_namespace_read(dependency).unwrap()
    else {
        panic!("dependency namespace");
    };
    let SourceMemberTypeRead::Pending(pending_member) =
        records.source_member_type(&namespace_read, member).unwrap()
    else {
        panic!("member must be pending");
    };
    let (nested, element) = source_aggregate(&owner, "Late_Member_Type", 65066, &[]);
    let array = owner.intern_type(Type::FixedArray {
        element,
        length: 13,
    });
    let mut draft = owner
        .edit_source_members(dependency, &records.input_receipt())
        .unwrap();
    draft
        .definition_mut()
        .set_template_field_type(member, array)
        .unwrap();
    let (slot, _) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    producer
        .prepare_source_member(&records, &pending_member, &slot)
        .unwrap()
        .commit();
    let SourceMemberTypeRead::Ready(answer) =
        records.source_member_type(&namespace_read, member).unwrap()
    else {
        panic!("member completion");
    };
    assert_eq!(answer.ty(), array);
    let extra = owner.intern_constant(ConstantValue::Integer(73.into()));
    let extra_input = owner.records().selected_values([], [extra]).unwrap();
    producer.admit_selected_values(&extra_input).unwrap();
    assert_eq!(
        records.constant_record(extra).as_deref(),
        Some(&ConstantValue::Integer(73.into()))
    );
    let (pending, content) = publish_content_from_records(&owner, &producer, &records, aggregate);
    producer
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    let admission = receiver.prepare_selected_values(&selected).unwrap();
    let frozen = admission.freeze_selected(admission.receipt()).unwrap();
    admission.commit();
    drop(records);
    drop(producer);
    let frozen_records = frozen.image_records();
    assert_eq!(
        frozen_records.constant_record(extra).as_deref(),
        Some(&ConstantValue::Integer(73.into()))
    );
    assert_eq!(
        frozen_records
            .aggregate_identity(nested)
            .unwrap()
            .0
            .qualified_name,
        "Late_Member_Type"
    );
    assert_eq!(
        frozen_records.type_record(array).as_deref(),
        Some(&Type::FixedArray {
            element,
            length: 13
        })
    );
    let Some(SourceNamespaceRead::Ready(namespace)) =
        frozen_records.source_namespace_read(dependency).unwrap()
    else {
        panic!("retained member namespace");
    };
    let SourceMemberTypeRead::Ready(answer) = frozen_records
        .source_member_type(&namespace, member)
        .unwrap()
    else {
        panic!("retained member");
    };
    assert_eq!(answer.ty(), array);
}

#[test]
fn direct_content_commit_keeps_late_supporting_aggregate_for_new_readers() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, member) = source_record(&owner);
    let image = Arc::new(owner.snapshot());
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let receiver_records = receiver.record_scope().unwrap();
    let producer = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = producer.record_scope().unwrap();
    let namespace = publish_namespace_from_records(&owner, &producer, &records, aggregate);
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        receiver_records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("receiver must request the original namespace");
    };
    receiver
        .prepare_source_namespace(&receiver_records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending_content)) =
        receiver_records.source_content_read(aggregate).unwrap()
    else {
        panic!("receiver must request content");
    };

    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (helper, helper_type) =
        source_aggregate(&owner, "Late_Support", 65068, &[("value", number)]);
    let helper_record = owner.records().aggregate_record(helper).unwrap();
    let mut draft = owner
        .edit_source_members(aggregate, &owner.records().input_receipt())
        .unwrap();
    draft
        .definition_mut()
        .set_template_field_type(member, helper_type)
        .unwrap();
    let (slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("content: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("completed content");
    };
    let prepared = receiver
        .prepare_source_content(&receiver_records, &pending_content, &content)
        .unwrap();
    let preview = prepared
        .preview_image(&receiver, prepared.receipt())
        .unwrap();
    assert!(Arc::ptr_eq(
        preview
            .image_records()
            .aggregate_record(helper)
            .as_ref()
            .unwrap(),
        &helper_record
    ));
    prepared.commit();
    let dependent = receiver.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &dependent
            .aggregate_record(helper)
            .expect("committed helper"),
        &helper_record
    ));
    assert_eq!(
        dependent
            .aggregate_record(helper)
            .unwrap()
            .field_member_named("value")
            .unwrap()
            .unwrap()
            .ty(),
        Some(number)
    );
}

#[test]
fn direct_content_admission_retains_cross_image_member_dependencies() {
    use crate::MemberPathRecords as _;

    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, _) =
        source_aggregate(&owner, "Direct_Dependency", 65063, &[("value", number)]);
    let (aggregate, _) = source_aggregate(&owner, "Direct_Consumer", 65064, &[]);
    let image = Arc::new(owner.snapshot());
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let receiving_records = receiver.record_scope().unwrap();
    let producer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = producer.record_scope().unwrap();
    publish_namespace_from_records(&owner, &producer, &records, dependency);
    let Some(SourceNamespaceRead::Ready(namespace)) =
        records.source_namespace_read(dependency).unwrap()
    else {
        panic!("dependency namespace");
    };
    let member = namespace.definition().template_fields().unwrap().members()[0].identity;
    let SourceMemberTypeRead::Ready(_) = records.source_member_type(&namespace, member).unwrap()
    else {
        panic!("dependency member");
    };
    let namespace = publish_namespace_from_records(&owner, &producer, &records, aggregate);
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        receiving_records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("receiver namespace");
    };
    receiver
        .prepare_source_namespace(&receiving_records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) =
        receiving_records.source_content_read(aggregate).unwrap()
    else {
        panic!("receiver content");
    };
    let (_, content) = publish_content_with_namespace(&owner, &records, aggregate, &namespace);
    let before = receiving_records.input_receipt();
    let prepared = receiver
        .prepare_source_content(&receiving_records, &pending, &content)
        .unwrap();
    let _preview = prepared
        .preview_image(&receiver, prepared.receipt())
        .unwrap();
    drop(prepared);
    assert!(receiving_records.input_receipt().same_inputs(&before));
    assert!(matches!(
        receiving_records.source_namespace_read(dependency).unwrap(),
        Some(SourceNamespaceRead::Pending(_))
    ));
    let prepared = receiver
        .prepare_source_content(&receiving_records, &pending, &content)
        .unwrap();
    let frozen = prepared
        .preview_image(&receiver, prepared.receipt())
        .unwrap();
    prepared.commit();
    drop(records);
    drop(producer);
    let frozen_records = frozen.image_records();
    let Some(SourceNamespaceRead::Ready(namespace)) =
        frozen_records.source_namespace_read(dependency).unwrap()
    else {
        panic!("retained dependency namespace");
    };
    let SourceMemberTypeRead::Ready(answer) = frozen_records
        .source_member_type(&namespace, member)
        .unwrap()
    else {
        panic!("retained dependency member");
    };
    assert_eq!(answer.ty(), number);
}

#[test]
fn selected_content_rejects_another_publication_of_the_same_root() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, dependency_type) =
        source_aggregate(&owner, "Dependency", 64310, &[("value", number)]);
    let (aggregate, _) = source_aggregate(&owner, "Selected", 64311, &[("value", dependency_type)]);
    let (reader_target, _) = source_aggregate(&owner, "ReaderTarget", 64312, &[("value", number)]);
    let image = Arc::new(owner.snapshot());
    let producer = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = producer.record_scope().unwrap();
    let (pending, first) = publish_content(&owner, &producer, &records, aggregate);
    producer
        .prepare_source_content(&records, &pending, &first)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    drop(records);
    let writer_records = producer.record_scope().unwrap();
    let (reader_pending, writer) =
        publish_content(&owner, &producer, &writer_records, reader_target);
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    // The target has no physical dependency on Selected. Only this caller
    // used its first publication to select the target.
    let first_reader = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let scope = first_reader.record_scope().unwrap();
    first_reader
        .prepare_selected_source_content(&scope, &reader_pending, &writer, Some(&selected))
        .unwrap()
        .commit();
    assert!(scope.input_receipt().contains_source_content(aggregate));
    let other = owner.construction_for_image(image).unwrap();
    let records = other.record_scope().unwrap();
    let replacement_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let mut replacement = owner
        .edit_source_members(dependency, &owner.records().input_receipt())
        .unwrap();
    let member = replacement
        .definition()
        .template_fields()
        .unwrap()
        .members()[0]
        .identity;
    replacement
        .definition_mut()
        .set_template_field_type(member, replacement_type)
        .unwrap();
    restore_source_draft(&owner, replacement);
    let (_, second) = publish_content(&owner, &other, &records, aggregate);
    assert!(Arc::ptr_eq(first.definition(), second.definition()));
    assert!(!first.same_publication(&second));
    assert!(
        matches!(receiver.prepare_selected_values(&selected), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate || id == dependency)
    );
    let fresh = receiver.record_scope().unwrap();
    let before = fresh.input_receipt();
    assert!(
        matches!(receiver.prepare_selected_source_content(&fresh, &reader_pending, &writer, Some(&selected)), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate || id == dependency)
    );
    assert!(fresh.input_receipt().same_inputs(&before));
    assert!(matches!(
        fresh.source_namespace_read(reader_target).unwrap(),
        Some(SourceNamespaceRead::Pending(_))
    ));
    // The unchanged target writer alone is still admissible in that scope.
    receiver
        .prepare_source_content(&fresh, &reader_pending, &writer)
        .unwrap()
        .commit();
    assert!(!fresh.input_receipt().contains_source_content(aggregate));
}

#[test]
fn selected_content_cannot_be_reissued_by_a_foreign_receipt_owner() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Selected", 64312, &[("value", number)]);
    let producer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = producer.record_scope().unwrap();
    let (pending, content) = publish_content(&owner, &producer, &records, aggregate);
    producer
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let mut selected = records.input_receipt();
    let mut stores = owner.read().clone();
    stores.aggregates.clear_source_contents();
    let foreign = SemanticStoreOwner::from_fixture_stores(stores);
    let receiver = foreign
        .construction_for_image(Arc::new(foreign.snapshot()))
        .unwrap();
    assert!(matches!(
        receiver.prepare_selected_values(&selected),
        Err(SemanticInputError::DifferentOwner)
    ));
    selected.owner = foreign.owner_id();
    selected
        .source_members
        .retain(|_, read| matches!(read, SourceRead::Content(_)));
    assert!(matches!(
        receiver.prepare_selected_values(&selected),
        Err(SemanticInputError::DifferentOwner)
    ));
}

#[test]
fn completed_content_rejects_an_equal_distinct_enum_root() {
    let owner = SemanticStoreOwner::new();
    let enumeration = completed_source_enum(&owner);
    let enum_type = owner.intern_type(Type::Aggregate {
        definition: enumeration,
        arguments: Vec::new(),
    });
    let (dependent, _) = source_aggregate(&owner, "Dependent_Enum", 64261, &[("mode", enum_type)]);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let (pending, content) = publish_content(&owner, &construction, &records, dependent);
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();

    republish_equal_source_record(&owner, enumeration);

    assert!(matches!(
        owner.edit_source_members(dependent, &records.input_receipt()),
        Err(SourceMemberPublicationError::Input(
            SemanticInputError::ChangedAggregate(id)
                | SemanticInputError::ChangedAggregateIdentity(id)
        )) if id == enumeration
    ));
}

fn publish_content_from_records(
    owner: &SemanticStoreOwner,
    construction: &SemanticConstruction<'_>,
    records: &SemanticRecords<'_>,
    aggregate: AggregateId,
) -> (PendingSourceContentRead, PublishedSourceMembers) {
    publish_content_using(owner, construction, records, aggregate, || {
        records.input_receipt()
    })
}

fn publish_content_using(
    owner: &SemanticStoreOwner,
    construction: &SemanticConstruction<'_>,
    records: &SemanticRecords<'_>,
    aggregate: AggregateId,
    selected_inputs: impl FnOnce() -> SemanticInputReceipt,
) -> (PendingSourceContentRead, PublishedSourceMembers) {
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("original namespace request");
    };
    let selected = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, &selected)
        .unwrap_or_else(|refusal| panic!("namespace: {:?}", refusal.reason));
    let (SourceMemberPublication::Namespace(namespace), mut draft) =
        publish_construction(owner, prepared)
    else {
        panic!("namespace publication");
    };
    construction
        .prepare_source_namespace(records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("content request");
    };
    draft.source_complete = true;
    let selected = selected_inputs();
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("content: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(owner, prepared) else {
        panic!("content publication");
    };
    (pending, content)
}

fn publish_namespace_from_records(
    owner: &SemanticStoreOwner,
    construction: &SemanticConstruction<'_>,
    records: &SemanticRecords<'_>,
    aggregate: AggregateId,
) -> PublishedSourceNamespace {
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("pending source namespace");
    };
    let selected = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, &selected)
        .unwrap_or_else(|refusal| panic!("namespace: {:?}", refusal.reason));
    let SourceMemberPublication::Namespace(namespace) = publish(owner, prepared) else {
        panic!("namespace publication");
    };
    construction
        .prepare_source_namespace(records, &pending, &namespace)
        .unwrap()
        .commit();
    namespace
}

fn publish_content_with_namespace(
    owner: &SemanticStoreOwner,
    records: &SemanticRecords<'_>,
    aggregate: AggregateId,
    namespace: &PublishedSourceNamespace,
) -> (PendingSourceContentRead, PublishedSourceMembers) {
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("pending source content");
    };
    let selected = records.input_receipt();
    let draft = owner
        .edit_source_members(aggregate, &owner.records().input_receipt())
        .unwrap();
    let prepared = owner
        .prepare_source_members(draft, namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("content: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(owner, prepared) else {
        panic!("source content publication");
    };
    (pending, content)
}

#[test]
fn image_aggregate_facet_retains_the_installed_record_across_unrelated_updates() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (aggregate, _) = source_aggregate(&owner, "Projected_Source", 64259, &[("number", number)]);
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let records = construction.record_scope().unwrap();
    let definition = records.aggregate_record(aggregate).unwrap();
    let first_inputs = records.input_receipt();

    let original = SourceRead::image_aggregate(Arc::clone(&source), Arc::clone(&definition));
    assert!(original.same_read(&SourceRead::image_aggregate(
        Arc::clone(&source),
        Arc::clone(&definition),
    )));
    let reallocated =
        SourceRead::image_aggregate(Arc::clone(&source), Arc::new(definition.as_ref().clone()));
    assert!(!original.same_read(&reallocated));
    assert!(!Arc::ptr_eq(&definition, match &reallocated {
        SourceRead::ImageAggregate(read) => &read.definition,
        _ => unreachable!("image aggregate read"),
    }));

    let extra = owner.intern_constant(ConstantValue::Integer(107.into()));
    let other_image = Arc::new(owner.snapshot());
    assert_ne!(other_image.revision(), source.revision());
    let other_construction = owner
        .construction_for_image(Arc::clone(&other_image))
        .unwrap();
    let other_records = other_construction.record_scope().unwrap();
    assert!(other_records.aggregate_record(aggregate).is_some());
    let second_inputs = other_records.input_receipt();
    assert!(!first_inputs.same_inputs(&second_inputs));
    assert!(first_inputs.same_committed_inputs(&second_inputs));
    assert!(construction.freeze_selected(&first_inputs).is_ok());
    assert!(other_construction.freeze_selected(&second_inputs).is_ok());
    assert!(matches!(
        construction.freeze_selected(&second_inputs),
        Err(SemanticInputError::DifferentImage)
    ));
    assert!(other_records.constant_record(extra).is_some());
    assert!(!first_inputs.same_committed_inputs(&other_records.input_receipt()));
    let different_image = SourceRead::image_aggregate(other_image, Arc::clone(&definition));
    assert!(!original.same_read(&different_image));
    assert!(original.same_facet(&different_image));
    assert!(!original.same_facet(&reallocated));

    let mut changed_definition = definition.as_ref().clone();
    changed_definition.no_padding = true;
    let changed_record =
        SourceRead::image_aggregate(Arc::clone(&source), Arc::new(changed_definition));
    assert!(!original.same_read(&changed_record));
}

#[test]
fn source_image_aggregate_receipts_retain_captured_values_across_owner_updates() {
    for change_content in [false, true] {
        let owner = SemanticStoreOwner::new();
        let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
        let (aggregate, aggregate_type) =
            source_aggregate(&owner, "Source_Record", 64250, &[("number", number)]);
        let (dependent, _) =
            source_aggregate(&owner, "Dependent", 64258, &[("source", aggregate_type)]);
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let records = construction.record_scope().unwrap();
        let definition = records.aggregate_record(aggregate).unwrap();
        let selected = records.input_receipt();
        assert!(
            !selected.aggregates.iter().any(|(id, _)| *id == aggregate),
            "image aggregate reads replace their whole-record pin"
        );
        assert!(matches!(
            selected
                .source_members
                .get(&SourceReadKey::ImageAggregate(aggregate)),
            Some(SourceRead::ImageAggregate(_))
        ));
        construction
            .authenticates(&selected)
            .expect("captured source content belongs to this image");

        let source_draft = owner.edit_source_members(aggregate, &selected).unwrap();
        let prepared = owner
            .prepare_source_namespace(source_draft, &selected)
            .unwrap_or_else(|refusal| {
                panic!(
                    "an immutable source-image read keeps its selected aggregate value: {:?}",
                    refusal.reason
                )
            });
        assert!(prepared.prerequisite_inputs().same_inputs(&selected));
        drop(prepared);

        let mut draft = owner
            .edit_source_members(aggregate, &owner.records().input_receipt())
            .unwrap();
        if change_content {
            let member = draft.definition().template_fields().unwrap().members()[0].identity;
            let replacement_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
            draft
                .definition_mut()
                .set_template_field_type(member, replacement_type)
                .unwrap();
        } else {
            draft.definition_mut().source_complete = false;
        }
        restore_source_draft(&owner, draft);

        drop(
            owner
                .edit_source_members(dependent, &selected)
                .expect("captured source value remains available to another aggregate"),
        );
        assert!(Arc::ptr_eq(
            records.aggregate_record(aggregate).as_ref().unwrap(),
            &definition
        ));
    }
}

#[test]
fn completed_content_rejects_an_unissued_live_dependency_transition() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, dependency_type) =
        source_aggregate(&owner, "Dependency", 64251, &[("number", number)]);
    let (dependent, _) =
        source_aggregate(&owner, "Dependent", 64252, &[("value", dependency_type)]);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();

    let (pending, dependency_content) =
        publish_content(&owner, &construction, &records, dependency);
    construction
        .prepare_source_content(&records, &pending, &dependency_content)
        .unwrap()
        .commit();

    let (pending, dependent_content) =
        publish_content_from_records(&owner, &construction, &records, dependent);
    assert!(matches!(
        dependent_content.0.selected_aggregates.get(&dependency),
        Some(crate::aggregates::SelectedAggregateRecord::Content(publication))
            if publication.same_publication(&dependency_content)
    ));
    assert!(Arc::ptr_eq(
        dependent_content
            .0
            .inputs
            .aggregates
            .get(&dependency)
            .unwrap(),
        dependency_content.definition()
    ));
    assert!(
        !matches!(
            dependent_content.0.selected_aggregates.get(&dependency),
            Some(crate::aggregates::SelectedAggregateRecord::Pinned(_))
                | Some(crate::aggregates::SelectedAggregateRecord::Image(_))
        ),
        "typed content selection retains the exact source-content fact"
    );
    construction
        .prepare_source_content(&records, &pending, &dependent_content)
        .unwrap()
        .commit();

    drop(
        owner
            .edit_source_members(dependent, &records.input_receipt())
            .expect("issued dependency content authenticates"),
    );

    let mut incomplete = owner
        .edit_source_members(dependency, &owner.records().input_receipt())
        .unwrap();
    incomplete.definition_mut().source_complete = false;
    restore_source_draft(&owner, incomplete);

    let selected = records.input_receipt();
    assert!(matches!(
        selected
            .source_members
            .get(&SourceReadKey::Content(dependent)),
        Some(SourceRead::Content(publication))
            if publication.publication.same_publication(&dependent_content)
    ));
    assert!(
        !selected.aggregates.iter().any(|(id, _)| *id == dependency),
        "live receipt retains a superseded whole-record pin"
    );
    assert!(matches!(
        owner.edit_source_members(dependent, &selected),
        Err(SourceMemberPublicationError::Input(
            SemanticInputError::ChangedAggregateIdentity(id)
        )) if id == dependency
    ));
}

#[test]
fn committed_content_covers_shared_nested_exact_allocations() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (leaf, _) = source_aggregate(&owner, "Coverage_Leaf", 64301, &[("n", number)]);
    let (left, _) = source_aggregate(&owner, "Coverage_Left", 64302, &[("n", number)]);
    let (right, _) = source_aggregate(&owner, "Coverage_Right", 64303, &[("n", number)]);
    let (root, _) = source_aggregate(&owner, "Coverage_Root", 64304, &[("n", number)]);
    let (unrelated, _) = source_aggregate(&owner, "Coverage_Other", 64305, &[("n", number)]);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let (pending, leaf_content) = publish_content(&owner, &construction, &records, leaf);
    construction
        .prepare_source_content(&records, &pending, &leaf_content)
        .unwrap()
        .commit();
    for aggregate in [left, right] {
        let (pending, content) =
            publish_content_from_records(&owner, &construction, &records, aggregate);
        construction
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
    }
    let (pending, root_content) =
        publish_content_using(&owner, &construction, &records, root, || {
            let mut selected = records.input_receipt();
            selected
                .source_members
                .remove(&SourceReadKey::Content(leaf));
            selected
        });
    assert!(!root_content.0.inputs.aggregates.contains_key(&leaf));
    assert!(!matches!(
        root_content.0.selected_aggregates.get(&leaf),
        Some(crate::aggregates::SelectedAggregateRecord::Content(_))
    ));
    for id in [left, right] {
        let Some(crate::aggregates::SelectedAggregateRecord::Content(branch)) =
            root_content.0.selected_aggregates.get(&id)
        else {
            panic!("missing shared dependency branch");
        };
        assert!(matches!(
            branch.0.selected_aggregates.get(&leaf),
            Some(crate::aggregates::SelectedAggregateRecord::Content(_))
        ));
    }
    construction
        .prepare_source_content(&records, &pending, &root_content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    let read = selected
        .source_members
        .get(&SourceReadKey::Content(root))
        .unwrap();
    let exact = leaf_content.definition();
    assert!(leaf_content.retains_committed_record(exact));
    assert!(!leaf_content.retains_committed_record(&Arc::new((**exact).clone())));
    assert!(read.supersedes_aggregate(leaf, exact));
    assert!(!read.supersedes_aggregate(leaf, &Arc::new((**exact).clone())));
    let other = owner.records().aggregate_record(unrelated).unwrap();
    assert!(!read.supersedes_aggregate(unrelated, &other));
    assert_eq!(root_content.0.coverage.allocations(leaf).unwrap().len(), 1);
    for _ in 0..3 {
        let mut merged = selected.clone();
        merged.merge_selected(&selected).unwrap();
        assert!(read.supersedes_aggregate(leaf, exact));
    }
}

#[test]
fn coverage_keeps_distinct_historical_allocations_without_filter_authority() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (id, _) = source_aggregate(&owner, "Historical_Allocations", 64306, &[("n", number)]);
    let first = owner.records().aggregate_record(id).unwrap();
    let second = Arc::new(first.as_ref().clone());
    let mut original = AggregateCoverage::default();
    original.insert(Arc::clone(&first));
    assert!(!original.contains(id, &second));
    let mut successor = original.clone();
    successor.insert(Arc::clone(&second));
    assert!(successor.contains(id, &first));
    assert!(successor.contains(id, &second));
    assert!(!original.contains(id, &second));
    let mut collision = first.as_ref().clone();
    collision.id = AggregateId(id.0 + u64::BITS);
    assert!(!successor.contains(collision.id, &collision));
}

#[test]
fn coverage_snapshots_pin_exact_allocations_across_aggregate_id_bits() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (id, _) = source_aggregate(&owner, "Coverage_Bits", 64307, &[("n", number)]);
    let template = owner.records().aggregate_record(id).unwrap();
    let ids = [
        0,
        0x8000_0000,
        u32::MAX,
        1,
        0x8000_0001,
        64,
        65,
        0x1_0000,
        0x1_0001,
        127,
        128,
        255,
        256,
    ];
    for reverse in [false, true] {
        let mut records: Vec<_> = ids
            .iter()
            .map(|id| {
                let mut record = template.as_ref().clone();
                record.id = AggregateId(*id);
                Arc::new(record)
            })
            .collect();
        if reverse {
            records.reverse();
        }
        let mut coverage = AggregateCoverage::default();
        let mut snapshots = Vec::new();
        for record in &records {
            snapshots.push(coverage.clone());
            coverage.insert(Arc::clone(record));
        }
        for (count, snapshot) in snapshots.iter().enumerate() {
            assert_eq!(snapshot.aggregate_count(), count);
            for (index, record) in records.iter().enumerate() {
                assert_eq!(snapshot.contains(record.id, record), index < count);
            }
        }
        assert_eq!(coverage.aggregate_count(), ids.len());
        for record in &records {
            assert!(coverage.contains(record.id, record));
            assert!(!coverage.contains(record.id, &record.as_ref().clone()));
        }
    }
}

#[test]
fn source_content_admission_uses_nested_dependency_succession() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (leaf, leaf_type) = source_aggregate(&owner, "Nested_Leaf", 64310, &[("n", number)]);
    let (branch, _) = source_aggregate(&owner, "Nested_Branch", 64311, &[("n", number)]);
    let (root, _) = source_aggregate(&owner, "Nested_Root", 64312, &[("leaf", leaf_type)]);
    let mut incomplete = owner
        .edit_source_members(leaf, &owner.records().input_receipt())
        .unwrap();
    incomplete.source_complete = false;
    restore_source_draft(&owner, incomplete);
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = construction.record_scope().unwrap();
    let old_leaf = records.aggregate_record(leaf).unwrap();
    let (pending, leaf_content) =
        publish_content_from_records(&owner, &construction, &records, leaf);
    construction
        .prepare_source_content(&records, &pending, &leaf_content)
        .unwrap()
        .commit();
    let (pending, branch_content) =
        publish_content_from_records(&owner, &construction, &records, branch);
    construction
        .prepare_source_content(&records, &pending, &branch_content)
        .unwrap()
        .commit();
    let (_, root_content) = publish_content_using(&owner, &construction, &records, root, || {
        let mut selected = records.input_receipt();
        selected
            .source_members
            .remove(&SourceReadKey::Content(leaf));
        selected
    });
    assert!(!matches!(
        root_content.0.selected_aggregates.get(&leaf),
        Some(crate::aggregates::SelectedAggregateRecord::Content(_))
    ));
    assert!(Arc::ptr_eq(
        &root_content.0.inputs.aggregates[&leaf],
        leaf_content.definition()
    ));
    assert!(!Arc::ptr_eq(
        &root_content.0.inputs.aggregates[&leaf],
        &old_leaf
    ));
    let consumer = owner.construction_for_image(image).unwrap();
    let consumer_records = consumer.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &consumer_records.aggregate_record(leaf).unwrap(),
        &old_leaf
    ));
    let Some(SourceNamespaceRead::Pending(pending)) =
        consumer_records.source_namespace_read(root).unwrap()
    else {
        panic!("pending root namespace");
    };
    consumer
        .prepare_source_namespace(&consumer_records, &pending, root_content.namespace())
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &consumer_records.aggregate_record(leaf).unwrap(),
        &old_leaf
    ));
    let Some(SourceContentRead::Pending(pending)) =
        consumer_records.source_content_read(root).unwrap()
    else {
        panic!("pending root content");
    };
    let admitted = consumer
        .prepare_source_content(&consumer_records, &pending, &root_content)
        .expect("the nested leaf publication authorizes its captured predecessor")
        .commit();
    assert!(Arc::ptr_eq(&admitted, root_content.definition()));
}

#[test]
fn source_content_fact_is_shared_after_unrelated_publication() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (leaf, leaf_type) = source_aggregate(&owner, "Stable_Leaf", 64330, &[("n", number)]);
    let (root, _) = source_aggregate(&owner, "Stable_Root", 64331, &[("leaf", leaf_type)]);

    let image_a = Arc::new(owner.snapshot());
    let old_root = Arc::clone(image_a.aggregates().get(root).unwrap());
    let construction_a = owner.construction_for_image(Arc::clone(&image_a)).unwrap();
    let records_a = construction_a.record_scope().unwrap();
    let leaf_namespace = publish_namespace_from_records(&owner, &construction_a, &records_a, leaf);
    let root_namespace = publish_namespace_from_records(&owner, &construction_a, &records_a, root);
    let Some(SourceContentRead::Pending(leaf_pending)) =
        records_a.source_content_read(leaf).unwrap()
    else {
        panic!("pending leaf content for consumer A");
    };
    let Some(SourceContentRead::Pending(root_pending)) =
        records_a.source_content_read(root).unwrap()
    else {
        panic!("pending root content for consumer A");
    };

    let (_, leaf_content) =
        publish_content_with_namespace(&owner, &records_a, leaf, &leaf_namespace);
    construction_a
        .prepare_source_content(&records_a, &leaf_pending, &leaf_content)
        .unwrap()
        .commit();
    let (_, root_content) =
        publish_content_with_namespace(&owner, &records_a, root, &root_namespace);
    assert!(!root_content.proves_aggregate_transition(&old_root));

    let (unrelated, _) = source_aggregate(&owner, "Unrelated_Source", 64332, &[("n", number)]);
    let unrelated_image = Arc::new(owner.snapshot());
    let unrelated_construction = owner
        .construction_for_image(Arc::clone(&unrelated_image))
        .unwrap();
    let unrelated_records = unrelated_construction.record_scope().unwrap();
    let unrelated_namespace = publish_namespace_from_records(
        &owner,
        &unrelated_construction,
        &unrelated_records,
        unrelated,
    );
    let (unrelated_pending, unrelated_content) =
        publish_content_with_namespace(&owner, &unrelated_records, unrelated, &unrelated_namespace);
    unrelated_construction
        .prepare_source_content(&unrelated_records, &unrelated_pending, &unrelated_content)
        .unwrap()
        .commit();

    let later_image = Arc::new(owner.snapshot());
    let builder = later_image.builder();
    assert!(builder.aggregates.source_content(root).is_none());
    let construction_b = owner.construction_for_image(later_image).unwrap();
    let records_b = construction_b.record_scope().unwrap();
    let Some(SourceContentRead::Ready(root_b)) = records_b.source_content_read(root).unwrap()
    else {
        panic!("later consumer B must demand the same published root fact");
    };
    assert!(Arc::ptr_eq(&root_b, root_content.definition()));

    let a_root = construction_a
        .prepare_source_content(&records_a, &root_pending, &root_content)
        .expect("consumer A resumes against its original pending read")
        .commit();
    assert!(Arc::ptr_eq(&a_root, &root_b));

    let a_receipt = records_a.input_receipt();
    let b_receipt = records_b.input_receipt();
    assert!(
        !b_receipt
            .source_members
            .contains_key(&SourceReadKey::Namespace(root))
    );
    let (Some(SourceRead::Content(a_read)), Some(SourceRead::Content(b_read))) = (
        a_receipt.source_members.get(&SourceReadKey::Content(root)),
        b_receipt.source_members.get(&SourceReadKey::Content(root)),
    ) else {
        panic!("both consumers retain their selected source-content fact");
    };
    assert!(a_read.publication.same_publication(&b_read.publication));
    assert!(a_read.publication.same_publication(&root_content));
}

#[test]
fn instance_members_admit_only_the_issued_source_content_successor() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, _) = source_aggregate(&owner, "Dependency", 64320, &[("n", number)]);
    let (instance, _) = source_aggregate(&owner, "Instance", 64321, &[("n", number)]);
    let mut incomplete = owner
        .edit_source_members(dependency, &owner.records().input_receipt())
        .unwrap();
    incomplete.source_complete = false;
    restore_source_draft(&owner, incomplete);
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = construction.record_scope().unwrap();
    let previous = records.aggregate_record(dependency).unwrap();
    let (pending, content) =
        publish_content_from_records(&owner, &construction, &records, dependency);
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let completed = Arc::clone(content.definition());
    assert!(content.proves_aggregate_transition(&previous));
    let mut inputs = crate::aggregates::AggregateFinalizationInputs::default();
    inputs.aggregates.insert(dependency, Arc::clone(&completed));
    let members = PublishedAggregateMembers {
        owner: owner.owner_id(),
        definition: Arc::clone(owner.records().aggregate_record(instance).as_ref().unwrap()),
        inputs: Arc::new(inputs),
    };
    let mut foreign = members.clone();
    Arc::make_mut(&mut foreign.inputs)
        .aggregates
        .insert(dependency, Arc::new(completed.as_ref().clone()));
    assert!(matches!(
        construction.admit_published_members(foreign),
        Err(SemanticInputError::ChangedAggregate(id)) if id == dependency
    ));
    construction
        .admit_published_members(members)
        .expect("issued completion authorizes its exact predecessor");
}

#[test]
fn active_source_content_back_edge_does_not_authenticate_a_later_live_value() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (back_edge, back_edge_type) =
        source_aggregate(&owner, "Back_Edge", 64280, &[("number", number)]);
    let (aggregate, _) = source_aggregate(&owner, "Content", 64281, &[("next", back_edge_type)]);

    let mut incomplete = owner
        .edit_source_members(back_edge, &owner.records().input_receipt())
        .unwrap();
    incomplete.definition_mut().source_complete = false;
    restore_source_draft(&owner, incomplete);

    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let Some(SourceNamespaceRead::Pending(pending_back_edge_namespace)) =
        records.source_namespace_read(back_edge).unwrap()
    else {
        panic!("back-edge namespace request");
    };
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("source namespace request");
    };
    let selected = records.input_receipt();
    let back_edge_namespace = close_namespace(&owner, back_edge, &selected);
    let namespace = close_namespace(&owner, aggregate, &selected);
    construction
        .prepare_source_namespace(&records, &pending_back_edge_namespace, &back_edge_namespace)
        .unwrap()
        .commit();
    construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending_back_edge_content)) =
        records.source_content_read(back_edge).unwrap()
    else {
        panic!("active back-edge content request");
    };
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("content request");
    };
    let mut active = owner
        .edit_source_members(back_edge, &owner.records().input_receipt())
        .unwrap();
    let mut provisional = active.definition().clone();
    provisional.source_complete = true;
    let provisional = Arc::new(provisional);
    let selected = records.input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let refusal = match owner.prepare_source_members(draft, &namespace, &selected, &[]) {
        Err(refusal) => refusal,
        Ok(_) => panic!("unmarked incomplete dependencies are not accepted"),
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::Dependencies(
            crate::AggregateFinalizationInputReason::MissingReferencedAggregate,
        )
    );

    records
        .record_provisional_source_content(ProvisionalSourceContent::new(
            pending_back_edge_content
                .namespace()
                .expect("physical source namespace")
                .clone(),
            Arc::clone(&provisional),
        ))
        .unwrap();
    let selected = records.input_receipt();
    let prepared = owner
        .prepare_source_members(refusal.input, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("active source back-edge: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("source content publication");
    };
    assert!(content.0.inputs.nominal.contains_key(&back_edge));
    assert!(content.0.inputs.provisional_aggregates.contains(&back_edge));
    assert!(
        content
            .0
            .selected
            .source_members
            .contains_key(&SourceReadKey::ProvisionalContent(back_edge))
    );
    assert!(Arc::ptr_eq(
        content.0.inputs.aggregates.get(&back_edge).unwrap(),
        &provisional
    ));
    assert!(matches!(
        content.0.selected_aggregates.get(&back_edge),
        Some(crate::aggregates::SelectedAggregateRecord::Provisional(selected))
            if Arc::ptr_eq(selected, &provisional)
    ));

    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    assert!(matches!(
        records.source_content_read(back_edge).unwrap(),
        Some(SourceContentRead::Pending(_))
    ));

    let second_construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let second_records = second_construction.record_scope().unwrap();
    let Some(SourceNamespaceRead::Pending(second_pending_namespace)) =
        second_records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("second source namespace request");
    };
    second_construction
        .prepare_source_namespace(&second_records, &second_pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(second_pending)) =
        second_records.source_content_read(aggregate).unwrap()
    else {
        panic!("second source content request");
    };
    let SemanticConstructionBacking::Image { member_facets, .. } = &second_construction.backing
    else {
        panic!("image construction");
    };
    let conflicting = Arc::new(provisional.as_ref().clone());
    member_facets.lock().unwrap().0.insert(
        MemberFacetKey::ProvisionalAggregate(back_edge),
        Arc::new(MemberFacet::ProvisionalAggregate(Arc::clone(&conflicting))),
    );
    let before = second_records.input_receipt();
    assert!(matches!(
        second_construction.prepare_source_content(&second_records, &second_pending, &content),
        Err(SemanticInputError::ChangedAggregate(id)) if id == back_edge
    ));
    assert!(second_records.input_receipt().same_inputs(&before));
    let mut facets = member_facets.lock().unwrap();
    assert!(matches!(
        facets.0.remove(&MemberFacetKey::ProvisionalAggregate(back_edge)).as_deref(),
        Some(MemberFacet::ProvisionalAggregate(existing)) if Arc::ptr_eq(existing, &conflicting)
    ));
    drop(facets);
    second_construction
        .prepare_source_content(&second_records, &second_pending, &content)
        .unwrap()
        .commit();
    let dependent = second_construction.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &dependent.aggregate_record(back_edge).unwrap(),
        &provisional
    ));
    assert!(matches!(
        dependent.source_content_read(back_edge).unwrap(),
        Some(SourceContentRead::Pending(_))
    ));
    assert!(Arc::ptr_eq(
        &second_records.aggregate_record(back_edge).unwrap(),
        &provisional
    ));
    assert!(matches!(
        second_records.source_content_read(back_edge).unwrap(),
        Some(SourceContentRead::Pending(pending))
            if pending.namespace().is_some_and(|read|
                read.namespace.same_publication(&back_edge_namespace))
    ));
    let receiving = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let selected = second_records.input_receipt();
    let transfer = receiving
        .prepare_selected_values(&selected)
        .expect("receipt admission retains the same active back-edge");
    let frozen = transfer.freeze_selected(transfer.receipt()).unwrap();
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(back_edge).unwrap(),
        &provisional
    ));
    transfer.commit();

    active.definition_mut().source_complete = true;
    active.publish(owner.records().input_receipt()).unwrap();
    for selected in [records.input_receipt(), second_records.input_receipt()] {
        assert!(matches!(
            owner.edit_source_members(aggregate, &selected),
            Err(SourceMemberPublicationError::Input(
                SemanticInputError::ChangedAggregateIdentity(id)
            )) if id == back_edge
        ));
    }
}

#[test]
fn completed_content_rejects_an_equal_source_dependency_without_its_receipt() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, dependency_type) =
        source_aggregate(&owner, "Dependency", 64253, &[("number", number)]);
    let (dependent, _) =
        source_aggregate(&owner, "Dependent", 64254, &[("value", dependency_type)]);
    let original_dependency = owner.records().aggregate_record(dependency).unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let (pending, dependent_content) = publish_content(&owner, &construction, &records, dependent);

    let captured = dependent_content
        .0
        .inputs
        .aggregates
        .get(&dependency)
        .unwrap();
    assert!(Arc::ptr_eq(captured, &original_dependency));
    assert!(!matches!(
        dependent_content.0.selected_aggregates.get(&dependency),
        Some(crate::aggregates::SelectedAggregateRecord::Content(_))
    ));
    construction
        .prepare_source_content(&records, &pending, &dependent_content)
        .unwrap()
        .commit();

    republish_equal_source_record(&owner, dependency);
    let replacement = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let replacement_records = replacement.record_scope().unwrap();
    let (_, replacement_content) =
        publish_content(&owner, &replacement, &replacement_records, dependency);
    assert!(!Arc::ptr_eq(
        &original_dependency,
        replacement_content.definition()
    ));
    assert_eq!(
        original_dependency.as_ref(),
        replacement_content.definition().as_ref()
    );

    assert!(matches!(
        owner.edit_source_members(dependent, &records.input_receipt()),
        Err(SourceMemberPublicationError::Input(
            SemanticInputError::ChangedAggregate(id)
        )) if id == dependency
    ));
}

#[test]
fn image_receipts_keep_their_captured_value_after_equal_source_republication() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, _) = source_aggregate(&owner, "Dependency", 64255, &[("number", number)]);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let original = records.aggregate_record(dependency).unwrap();
    let selected = records.input_receipt();
    assert!(!selected.aggregates.iter().any(|(id, _)| *id == dependency));
    assert!(matches!(
        selected
            .source_members
            .get(&SourceReadKey::ImageAggregate(dependency)),
        Some(SourceRead::ImageAggregate(_))
    ));
    construction
        .authenticates(&selected)
        .expect("image aggregate receipt belongs to its construction");

    republish_equal_source_record(&owner, dependency);
    let replacement = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let replacement_records = replacement.record_scope().unwrap();
    let (_, content) = publish_content(&owner, &replacement, &replacement_records, dependency);
    assert!(!Arc::ptr_eq(&original, content.definition()));
    assert_eq!(original.as_ref(), content.definition().as_ref());

    drop(
        owner
            .edit_source_members(dependency, &selected)
            .expect("the exact image receipt retains its captured value"),
    );
}

#[test]
fn receipt_backed_source_content_transition_replaces_a_pending_default() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let unresolved = owner.intern_type(Type::Unknown {
        name: "CPU_Tag".into(),
    });
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Image_Read".into(),
            source_fingerprint: 64264,
        })
        .unwrap();
    let aggregate = draft.id();
    let source = AggregateSourceId::new(64264, TextRange::new(0, 80));
    draft.set_source(source);
    let mut fields = MemberProductBuilder::new();
    fields
        .push(AggregateMemberRecord::compiler_owned(
            AggregateMemberId {
                source,
                range: TextRange::new(10, 20),
                ordinal: 0,
            },
            "number".into(),
            FieldSpec {
                ty: FieldTypeSpec::Known(unresolved),
                initialization: FieldInitializationSpec::AwaitingOwner(
                    AggregateMemberInitializerOccurrence::TokenRange(TextRange::new(17, 20)),
                ),
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        ))
        .unwrap();
    draft.set_template_fields(fields.finish());
    complete_empty_member_products(draft.definition_mut());
    draft.publish(owner.records().input_receipt()).unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let original = records.aggregate_record(aggregate).unwrap();
    let selected = records.input_receipt();
    assert!(matches!(
        selected
            .source_members
            .get(&SourceReadKey::ImageAggregate(aggregate)),
        Some(SourceRead::ImageAggregate(image)) if Arc::ptr_eq(&original, &image.definition)
    ));

    let publication_records = construction.record_scope().unwrap();
    let Some(SourceNamespaceRead::Pending(pending_namespace)) = publication_records
        .source_namespace_read(aggregate)
        .unwrap()
    else {
        panic!("original namespace request");
    };
    let selected_inputs = owner.records().input_receipt();
    let draft = owner
        .edit_source_members(aggregate, &selected_inputs)
        .unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, &selected_inputs)
        .unwrap_or_else(|refusal| panic!("namespace: {:?}", refusal.reason));
    let (SourceMemberPublication::Namespace(namespace), mut draft) =
        publish_construction(&owner, prepared)
    else {
        panic!("namespace publication");
    };
    construction
        .prepare_source_namespace(&publication_records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending_content)) =
        publication_records.source_content_read(aggregate).unwrap()
    else {
        panic!("content request");
    };
    let replacement_default = owner.intern_constant(ConstantValue::Integer(0.into()));
    set_field_semantics(
        &mut draft,
        number,
        FieldInitializationSpec::DeclaredDefault(replacement_default),
    );
    draft.source_complete = true;
    let selected_inputs = publication_records.input_receipt();
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected_inputs, &[])
        .unwrap_or_else(|refusal| panic!("content: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("content publication");
    };
    construction
        .prepare_source_content(&publication_records, &pending_content, &content)
        .unwrap()
        .commit();
    assert_ne!(
        original.field_member_named("number").unwrap().unwrap().ty(),
        content
            .definition()
            .field_member_named("number")
            .unwrap()
            .unwrap()
            .ty()
    );
    assert_eq!(
        original
            .field_member_named("number")
            .unwrap()
            .unwrap()
            .default_value(),
        None
    );
    assert_eq!(
        content
            .definition()
            .field_member_named("number")
            .unwrap()
            .unwrap()
            .default_value(),
        Some(replacement_default)
    );

    construction
        .freeze_selected(&selected)
        .expect("the selected image receipt retains its original aggregate value");
}

#[test]
fn completed_content_retains_its_selected_image_dependency_after_live_change() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, dependency_type) =
        source_aggregate(&owner, "Image_Dependency", 64262, &[("number", number)]);
    let (dependent, _) = source_aggregate(&owner, "Image_Dependent", 64263, &[(
        "value",
        dependency_type,
    )]);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let original = records.aggregate_record(dependency).unwrap();
    let (pending, content) =
        publish_content_from_records(&owner, &construction, &records, dependent);
    assert!(matches!(
        content.0.selected_aggregates.get(&dependency),
        Some(crate::aggregates::SelectedAggregateRecord::Image(_))
    ));
    assert!(Arc::ptr_eq(
        content.0.inputs.aggregates.get(&dependency).unwrap(),
        &original
    ));
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();

    let mut changed = owner
        .edit_source_members(dependency, &owner.records().input_receipt())
        .unwrap();
    let member = changed.definition().template_fields().unwrap().members()[0].identity;
    let replacement = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    changed
        .definition_mut()
        .set_template_field_type(member, replacement)
        .unwrap();
    restore_source_draft(&owner, changed);
    assert!(!Arc::ptr_eq(
        &original,
        &owner.records().aggregate_record(dependency).unwrap()
    ));

    drop(
        owner
            .edit_source_members(dependent, &records.input_receipt())
            .expect("completed content keeps its selected image dependency"),
    );
}

#[test]
fn content_input_closure_rejects_unproven_equal_source_republication() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (dependency, dependency_type) =
        source_aggregate(&owner, "Dependency", 64256, &[("number", number)]);
    let (dependent, _) =
        source_aggregate(&owner, "Dependent", 64257, &[("value", dependency_type)]);
    let original_dependency = owner.records().aggregate_record(dependency).unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let (pending, dependent_content) = publish_content(&owner, &construction, &records, dependent);
    assert!(Arc::ptr_eq(
        dependent_content
            .0
            .inputs
            .aggregates
            .get(&dependency)
            .unwrap(),
        &original_dependency
    ));
    assert!(!matches!(
        dependent_content.0.selected_aggregates.get(&dependency),
        Some(crate::aggregates::SelectedAggregateRecord::Content(_))
    ));
    construction
        .prepare_source_content(&records, &pending, &dependent_content)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &records.aggregate_record(dependency).unwrap(),
        &original_dependency
    ));

    let selected = records.input_receipt();
    assert!(
        !selected.aggregates.iter().any(|(id, _)| *id == dependency),
        "the dependent content receipt owns this captured source value"
    );

    republish_equal_source_record(&owner, dependency);
    let replacement = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let replacement_records = replacement.record_scope().unwrap();
    let (_, replacement_content) =
        publish_content(&owner, &replacement, &replacement_records, dependency);
    assert!(!Arc::ptr_eq(
        &original_dependency,
        replacement_content.definition()
    ));
    assert_eq!(
        original_dependency.as_ref(),
        replacement_content.definition().as_ref()
    );

    let mut incomplete = owner
        .edit_source_members(dependency, &owner.records().input_receipt())
        .unwrap();
    incomplete.definition_mut().source_complete = false;
    restore_source_draft(&owner, incomplete);

    assert!(matches!(
        owner.edit_source_members(dependent, &selected),
        Err(SourceMemberPublicationError::Input(
            SemanticInputError::ChangedAggregate(id)
        )) if id == dependency
    ));
}

#[test]
fn dependent_content_keeps_the_exact_selected_dependency_and_original_image() {
    for pin_dependency in [false, true] {
        let owner = SemanticStoreOwner::new();
        let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
        let (dependency, dependency_type) =
            source_aggregate(&owner, "Dependency", 64241, &[("number", number)]);
        let (dependent, _) =
            source_aggregate(&owner, "Dependent", 64242, &[("value", dependency_type)]);
        let mut incomplete = owner
            .records()
            .aggregate_record(dependency)
            .unwrap()
            .as_ref()
            .clone();
        incomplete.source_complete = false;
        owner
            .aggregates_mut()
            .restore(dependency, Arc::new(incomplete));
        let image = Arc::new(owner.snapshot());
        let original = Arc::clone(image.aggregates().get(dependency).unwrap());
        let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
        let records = construction.record_scope().unwrap();
        let (pending, content) = publish_content(&owner, &construction, &records, dependency);
        let selected = construction
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
        assert!(!Arc::ptr_eq(&original, &selected));
        drop(records);
        let records = construction.record_scope().unwrap();
        if pin_dependency {
            assert!(Arc::ptr_eq(
                &selected,
                &records.aggregate_record(dependency).unwrap()
            ));
        } else {
            assert!(records.input_receipt().aggregates.is_empty());
        }
        let (pending, dependent_content) =
            publish_content(&owner, &construction, &records, dependent);
        let candidate = dependent_content.0.definition.clone();
        let prepared = construction
            .prepare_source_content(&records, &pending, &dependent_content)
            .unwrap();
        prepared.commit();
        assert!(Arc::ptr_eq(
            &candidate,
            &records.aggregate_record(dependent).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &selected,
            &records.aggregate_record(dependency).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &original,
            image.aggregates().get(dependency).unwrap()
        ));
    }
}

#[test]
fn published_content_conflict_refuses_but_image_read_keeps_its_value() {
    for use_content_receipt in [false, true] {
        let owner = SemanticStoreOwner::new();
        let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
        let (stable, stable_type) =
            source_aggregate(&owner, "Stable", 64243, &[("stable", number)]);
        let (changed, changed_type) =
            source_aggregate(&owner, "Changed", 64244, &[("changed", number)]);
        let (dependent, _) = source_aggregate(&owner, "Dependent", 64245, &[
            ("first", stable_type),
            ("second", changed_type),
        ]);
        let image = Arc::new(owner.snapshot());
        let original = Arc::clone(image.aggregates().get(changed).unwrap());
        let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
        let records = construction.record_scope().unwrap();
        let (pending, stable_content) = publish_content(&owner, &construction, &records, stable);
        let stable_selected = construction
            .prepare_source_content(&records, &pending, &stable_content)
            .unwrap()
            .commit();
        let selected = if use_content_receipt {
            let (pending, content) = publish_content(&owner, &construction, &records, changed);
            construction
                .prepare_source_content(&records, &pending, &content)
                .unwrap()
                .commit()
        } else {
            Arc::clone(&original)
        };

        let replacement_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
        let mut changed_draft = owner
            .edit_source_members(changed, &owner.records().input_receipt())
            .unwrap();
        let changed_member = changed_draft
            .definition()
            .template_fields()
            .unwrap()
            .members()[0]
            .identity;
        changed_draft
            .definition_mut()
            .set_template_field_type(changed_member, replacement_type)
            .unwrap();
        restore_source_draft(&owner, changed_draft);

        let producer = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let producer_records = producer.record_scope().unwrap();
        let (_, newer) = publish_content(&owner, &producer, &producer_records, changed);
        assert!(!Arc::ptr_eq(&selected, &newer.0.definition));
        let (pending, dependent_content) =
            publish_content(&owner, &construction, &records, dependent);
        let candidate = Arc::clone(&dependent_content.0.definition);
        let before = records.input_receipt();
        assert!(
            matches!(
                construction.prepare_source_content(&records, &pending, &dependent_content),
                Err(SemanticInputError::ChangedAggregate(id)) if id == changed
            ),
            "use_content_receipt={use_content_receipt}"
        );
        assert!(before.same_inputs(&records.input_receipt()));
        assert!(Arc::ptr_eq(&candidate, &dependent_content.0.definition));
        assert!(Arc::ptr_eq(
            &stable_selected,
            &records.aggregate_record(stable).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &selected,
            &records.aggregate_record(changed).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &original,
            image.aggregates().get(changed).unwrap()
        ));
        assert!(matches!(
            records.source_content_read(dependent).unwrap(),
            Some(SourceContentRead::Pending(_))
        ));

        let corrective = owner
            .edit_source_members(dependent, &owner.records().input_receipt())
            .unwrap();
        if use_content_receipt {
            let original_draft = std::ptr::from_ref(&*corrective);
            let Err(refusal) =
                owner.prepare_closed_source_members(corrective, &records.input_receipt())
            else {
                panic!("conflicting published content must refuse correction");
            };
            assert!(matches!(
                refusal.reason,
                SourceMemberPublicationError::Input(SemanticInputError::ChangedAggregateIdentity(id))
                    if id == changed
            ));
            assert!(std::ptr::eq(original_draft, &*refusal.input));
            let mut corrective = refusal.input;
            let member = corrective.definition().template_fields().unwrap().members()[1].identity;
            corrective
                .definition_mut()
                .set_template_field_type(member, stable_type)
                .unwrap();
            let original = owner.records().aggregate_record(dependent).unwrap();
            let refusal = owner
                .prepare_closed_source_members(corrective, &owner.records().input_receipt())
                .err()
                .expect("a corrective draft cannot change completed content");
            assert!(matches!(
                refusal.reason,
                SourceMemberPublicationError::Storage(ref storage) if matches!(storage.as_ref(), AggregateWriteError::Internal {
                    aggregate, ..
                } if *aggregate == dependent)
            ));
            assert!(Arc::ptr_eq(
                owner.aggregates().get(dependent).unwrap(),
                &original
            ));
        } else {
            let prepared = owner
                .prepare_closed_source_members(corrective, &records.input_receipt())
                .unwrap_or_else(|refusal| {
                    panic!(
                        "captured image value remains available: {:?}",
                        refusal.reason
                    )
                });
            assert!(matches!(
                publish(&owner, prepared),
                SourceMemberPublication::ClosedMembers(_)
            ));
        }
    }
}

#[test]
fn source_content_dependency_admission_rejects_foreign_owner_and_image() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let (aggregate, _) = source_aggregate(&owner, "Local", 64246, &[("value", number)]);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let (pending, content) = publish_content(&owner, &construction, &records, aggregate);
    let candidate = Arc::clone(&content.0.definition);
    let another_image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert!(matches!(
        another_image.prepare_source_content(&records, &pending, &content),
        Err(SemanticInputError::DifferentImage)
    ));
    let foreign_owner = SemanticStoreOwner::new();
    let foreign = foreign_owner
        .construction_for_image(Arc::new(foreign_owner.snapshot()))
        .unwrap();
    let foreign_records = foreign.record_scope().unwrap();
    assert!(matches!(
        foreign.prepare_source_content(&foreign_records, &pending, &content),
        Err(SemanticInputError::DifferentOwner)
    ));
    assert!(Arc::ptr_eq(&candidate, &content.0.definition));
    assert!(matches!(
        records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Pending(_))
    ));
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &candidate,
        &records.aggregate_record(aggregate).unwrap()
    ));
}

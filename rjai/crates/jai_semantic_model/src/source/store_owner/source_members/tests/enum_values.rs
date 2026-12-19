use super::*;

fn source_enum(owner: &SemanticStoreOwner, kind: AggregateKind) -> AggregateId {
    let underlying = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind,
            qualified_name: "Direction".into(),
            source_fingerprint: 64300,
        })
        .unwrap();
    let aggregate = draft.id();
    draft.set_source(AggregateSourceId::new(64300, TextRange::new(0, 60)));
    draft.source_body_fingerprint = [43; 32];
    draft.underlying = Some(underlying);
    complete_empty_member_products(draft.definition_mut());
    draft.enum_members = crate::EnumMemberPublication::Pending;
    draft.source_complete = false;
    draft.publish(owner.records().input_receipt()).unwrap();
    aggregate
}

fn enum_members(
    source: AggregateSourceId,
    values: &[crate::ConstId],
) -> crate::EnumMemberPublication {
    let mut members = crate::EnumMemberBuilder::new();
    for (ordinal, &value) in values.iter().enumerate() {
        members
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source,
                    range: TextRange::new(10 + ordinal * 10, 15 + ordinal * 10),
                    ordinal: ordinal as u32,
                },
                format!("value_{ordinal}"),
                crate::EnumValue { value },
            ))
            .unwrap();
    }
    crate::EnumMemberPublication::complete(members)
}

#[test]
fn rechecking_closed_enum_content_keeps_its_original_publication() {
    for kind in [AggregateKind::Enum, AggregateKind::EnumFlags] {
        let owner = SemanticStoreOwner::new();
        let aggregate = source_enum(&owner, kind);
        let value = owner.intern_constant(crate::ConstantValue::Integer(29.into()));
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let records = construction.record_scope().unwrap();
        let Some(SourceContentRead::Pending(pending)) =
            records.source_content_read(aggregate).unwrap()
        else {
            panic!("enum content must await its original publication");
        };
        let mut draft = owner
            .edit_source_members(aggregate, &records.input_receipt())
            .unwrap();
        draft.enum_members = enum_members(draft.source.unwrap(), &[value]);
        draft.source_complete = true;
        let prepared = owner
            .prepare_closed_source_members(draft, &records.input_receipt())
            .unwrap_or_else(|refusal| panic!("close enum: {:?}", refusal.reason));
        let SourceMemberPublication::ClosedMembers(original) = publish(&owner, prepared) else {
            panic!("closed enum publication");
        };
        let current = owner.records();
        let root = current.aggregate_record(aggregate).unwrap();
        let draft = owner
            .edit_source_members(aggregate, &current.input_receipt())
            .unwrap();
        let prepared = owner
            .prepare_closed_source_members(draft, &current.input_receipt())
            .unwrap_or_else(|refusal| panic!("recheck enum: {:?}", refusal.reason));
        let SourceMemberPublication::ClosedMembers(rechecked) = publish(&owner, prepared) else {
            panic!("rechecked enum publication");
        };
        assert!(rechecked.same_publication(&original));
        assert!(
            owner
                .aggregates()
                .issued_source_content(aggregate)
                .unwrap()
                .same_publication(&original)
        );
        assert!(Arc::ptr_eq(
            &owner.records().aggregate_record(aggregate).unwrap(),
            &root,
        ));
        construction
            .prepare_source_content(&records, &pending, &original)
            .unwrap()
            .commit();
        assert_eq!(
            records
                .aggregate_record(aggregate)
                .unwrap()
                .enum_member_value("value_0")
                .unwrap(),
            Some(value),
        );
    }
}

#[test]
fn provisional_enum_content_admits_checked_access_and_keeps_exact_completed_identity() {
    for visibility in [
        crate::AggregateMemberVisibility::Export,
        crate::AggregateMemberVisibility::Module,
        crate::AggregateMemberVisibility::Private,
    ] {
        let owner = SemanticStoreOwner::new();
        let aggregate = source_enum(&owner, AggregateKind::Enum);
        let value = owner.intern_constant(crate::ConstantValue::Integer(23.into()));
        let physical = jai_base::UnitFingerprint([41; 32]);
        let module_root = jai_base::ModuleRootFingerprint([42; 32]);
        let seed_records = owner.records();
        seed_records.aggregate_record(aggregate).unwrap();
        let seed_inputs = seed_records.input_receipt();
        let mut seed = owner.edit_aggregate(aggregate, &seed_inputs).unwrap();
        let identity = AggregateMemberId {
            source: seed.source.unwrap(),
            range: TextRange::new(10, 20),
            ordinal: 0,
        };
        let mut member = AggregateMemberRecord::authored(
            identity,
            "VALUE".into(),
            crate::AggregateMemberSourceSite::TokenSource {
                owner: identity.source,
                file: None,
            },
            crate::AggregateMemberAccessPolicy::Lexical(crate::AggregateMemberAccess {
                visibility: crate::AggregateMemberVisibility::Module,
                origin: crate::MemberAccessOrigin::Instance {
                    physical,
                    module_root: jai_base::ModuleRootFingerprint(physical.0),
                },
            }),
            Vec::new(),
            crate::EnumValue { value },
        );
        let mut provisional = crate::EnumMemberBuilder::new();
        provisional.push(member.clone()).unwrap();
        seed.enum_members = crate::EnumMemberPublication::complete(provisional);
        seed.publish(seed_inputs).unwrap();

        let image = Arc::new(owner.snapshot());
        let root = image.aggregates().get(aggregate).unwrap().clone();
        let construction = owner.construction_for_image(image).unwrap();
        let records = construction.record_scope().unwrap();
        let Some(SourceContentRead::Pending(pending)) =
            records.source_content_read(aggregate).unwrap()
        else {
            panic!("discovery must not certify content");
        };
        assert_eq!(root.enum_member_value("VALUE").unwrap(), Some(value));
        member.source = crate::AggregateMemberSourceSite::Source(crate::AggregateMemberSource {
            logical: crate::test_support::declaration_issuer(
                jai_base::UnitId(2),
                jai_base::FileId(4),
            )
            .issue()
            .unwrap(),
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(2)),
            file: jai_base::FileId(4),
            revision: jai_base::SourceRevision(5),
            declaration: crate::SourceDeclarationOwner(9),
            occurrence: None,
        });
        member.access = crate::AggregateMemberAccessPolicy::Lexical(crate::AggregateMemberAccess {
            visibility,
            origin: crate::MemberAccessOrigin::Instance {
                physical,
                module_root,
            },
        });
        let mut checked = crate::EnumMemberBuilder::new();
        checked.push(member.clone()).unwrap();
        let mut draft = owner
            .edit_source_members(aggregate, &records.input_receipt())
            .unwrap();
        draft.enum_members = crate::EnumMemberPublication::complete(checked);
        draft.source_complete = true;
        let prepared = owner
            .prepare_closed_source_members(draft, &records.input_receipt())
            .unwrap_or_else(|refusal| panic!("checked enum: {:?}", refusal.reason));
        let SourceMemberPublication::ClosedMembers(content) = publish(&owner, prepared) else {
            panic!("closed checked enum");
        };
        assert!(content.proves_aggregate_transition(&root));
        assert!(!Arc::ptr_eq(&root, content.definition()));
        construction
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
        let selected = records.aggregate_record(aggregate).unwrap();
        assert!(Arc::ptr_eq(&selected, content.definition()));
        assert_eq!(
            selected.enum_members().unwrap().members(),
            std::slice::from_ref(&member)
        );
        for (origin, accessible) in [
            (
                crate::MemberAccessOrigin::Instance {
                    physical,
                    module_root,
                },
                true,
            ),
            (
                crate::MemberAccessOrigin::Instance {
                    physical: jai_base::UnitFingerprint([43; 32]),
                    module_root,
                },
                visibility != crate::AggregateMemberVisibility::Private,
            ),
            (
                crate::MemberAccessOrigin::Instance {
                    physical: jai_base::UnitFingerprint([44; 32]),
                    module_root: jai_base::ModuleRootFingerprint([45; 32]),
                },
                visibility == crate::AggregateMemberVisibility::Export,
            ),
        ] {
            assert_eq!(member.access.is_accessible_from(origin), accessible);
        }
        let later = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let later_records = later.record_scope().unwrap();
        let Some(SourceContentRead::Ready(reread)) =
            later_records.source_content_read(aggregate).unwrap()
        else {
            panic!("later consumer reads the existing completed content fact");
        };
        assert!(Arc::ptr_eq(
            &selected,
            &later_records.aggregate_record(aggregate).unwrap()
        ));
        assert!(Arc::ptr_eq(&selected, &reread));
        assert!(!content.proves_aggregate_transition(&selected));
    }
}

#[test]
fn frozen_nominal_enum_shell_retains_its_original_content_admission() {
    for kind in [AggregateKind::Enum, AggregateKind::EnumFlags] {
        let owner = SemanticStoreOwner::new();
        owner.intern_type(Type::Primitive(PrimitiveType::U8));
        let image = Arc::new(owner.snapshot());
        let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
        let aggregate = source_enum(&owner, kind);
        assert!(image.aggregates().get(aggregate).is_none());
        assert!(
            construction
                .records()
                .source_content_read(aggregate)
                .unwrap()
                .is_none(),
            "an unadmitted live declaration must remain invisible"
        );
        let selected = owner.records();
        selected
            .aggregate_identity(aggregate)
            .expect("original nominal identity");
        construction
            .admit_selected_values(&selected.input_receipt())
            .unwrap();
        let records = construction.records();
        records
            .aggregate_identity(aggregate)
            .expect("admitted nominal identity");
        let frozen = construction
            .freeze_selected(&records.input_receipt())
            .unwrap();
        let resumed = frozen.fork_for_construction(&owner).unwrap();
        let records = resumed.record_scope().unwrap();
        let Some(SourceContentRead::Pending(pending)) =
            records.source_content_read(aggregate).unwrap()
        else {
            panic!("the retained enum shell must supply a content request");
        };
        let mut draft = owner
            .edit_source_members(aggregate, &records.input_receipt())
            .unwrap();
        draft.enum_members = enum_members(draft.source.unwrap(), &[]);
        draft.source_complete = true;
        let prepared = owner
            .prepare_closed_source_members(draft, &records.input_receipt())
            .unwrap_or_else(|refusal| panic!("publish original enum: {:?}", refusal.reason));
        let SourceMemberPublication::ClosedMembers(content) = publish(&owner, prepared) else {
            panic!("original enum content");
        };
        resumed
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
        let pending = records
            .source_content_pending_read(aggregate)
            .unwrap()
            .expect("the completed read retains its original admission");
        resumed
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
        assert!(matches!(records.source_content_read(aggregate).unwrap(),
            Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, content.definition())));
    }
}

#[test]
fn canonical_enum_content_supersedes_selected_namespace_and_shape_reads() {
    for checked_shape in [false, true] {
        let owner = SemanticStoreOwner::new();
        let private_dependency = super::dependencies::completed_source_enum(&owner);
        let aggregate = source_enum(&owner, AggregateKind::Enum);
        let ty = owner.intern_type(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let value = owner.intern_constant(crate::ConstantValue::Integer(41.into()));
        let selected = owner.records().selected_values([ty], [value]).unwrap();
        let image = Arc::new(owner.snapshot());
        let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
        let records = construction.record_scope().unwrap();
        let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
        let namespace = draft.selected_member_namespace(ty, &selected).unwrap();
        construction
            .admit_selected_member_namespace(&namespace)
            .unwrap();
        assert!(
            matches!(
                owner.complete_member_namespace(&namespace, &[], [&selected]),
                Err(SemanticInputError::MemberProductUnavailable {
                    aggregate: pending,
                    error: crate::MemberProductUnavailable::Pending,
                }) if pending == aggregate
            ),
            "a concrete enum needs actual integer values before checked Shape"
        );
        assert!(records.source_content_read(aggregate).unwrap().is_none());
        let members = enum_members(draft.source.unwrap(), &[value]);
        let shape_input = if checked_shape {
            let shape = draft
                .selected_enum_member_shape(&namespace, &members, &selected)
                .unwrap();
            let proof = construction.admit_selected_member_shape(&shape).unwrap();
            assert!(matches!(records.source_content_read(aggregate).unwrap(),
                Some(SourceContentRead::Ready(definition)) if !definition.source_complete));
            Some(proof)
        } else {
            None
        };
        assert!(!records.input_receipt().contains_source_content(aggregate));
        let pending = records
            .source_content_pending_read(aggregate)
            .unwrap()
            .expect("the original root survives candidate selection");
        draft.enum_members = members;
        draft.source_complete = true;
        // The checked publication must prove it closed the exact Shape the reader pinned.
        let prepared = match &shape_input {
            Some(proof) => {
                let mut selected = construction.admit_selected_values(&selected).unwrap();
                // A checker can also carry its own accepted Shape. Closing
                // the writer retains its issuance, not a second selection.
                selected.merge_selected(proof).unwrap();
                let mut checking = proof.clone();
                let dependency = owner
                    .aggregates()
                    .issued_source_content(private_dependency)
                    .unwrap()
                    .clone();
                checking.source_members.insert(
                    SourceReadKey::Content(private_dependency),
                    dependency.committed_read(owner.owner_id()).unwrap(),
                );
                owner.prepare_checked_source_members(draft, &selected, &checking)
            },
            None => owner.prepare_closed_source_members(draft, &selected),
        }
        .unwrap_or_else(|refusal| panic!("canonical enum content: {:?}", refusal.reason));
        let SourceMemberPublication::ClosedMembers(content) = publish(&owner, prepared) else {
            panic!("canonical enum Content");
        };
        assert!(
            !content
                .selected_inputs()
                .source_members
                .contains_key(&SourceReadKey::SelectedShape(aggregate))
        );
        assert!(
            !content
                .0
                .selected_aggregates
                .contains_key(&private_dependency)
        );
        construction
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
        let Some(SourceContentRead::Ready(definition)) =
            records.source_content_read(aggregate).unwrap()
        else {
            panic!("Content admission must not leave the earlier candidate selected");
        };
        assert!(Arc::ptr_eq(&definition, content.definition()));
        assert!(definition.source_complete);
        assert_eq!(
            definition.enum_member_value("value_0").unwrap(),
            Some(value)
        );
        assert!(records.input_receipt().contains_source_content(aggregate));
        assert!(
            !records
                .input_receipt()
                .contains_source_content(private_dependency)
        );
        assert!(!image.aggregates().get(aggregate).unwrap().source_complete);

        if let Some(incoming) = shape_input {
            let shape_key = SourceReadKey::SelectedShape(aggregate);
            let content_key = SourceReadKey::Content(aggregate);
            let shape_read = incoming.source_members.get(&shape_key).unwrap();
            let SourceRead::SelectedShape(shape) = shape_read else {
                panic!("the original incoming read is a Shape");
            };
            assert!(content.closes_shape(shape));
            // A scoped Body can retain the earlier physical Shape as well as
            // the exact selected Content used to supply its default values.
            {
                let mut pins = records.aggregates.lock().unwrap();
                pins.insert(aggregate, Arc::clone(shape.definition()));
                pins.source.insert(shape_key, shape_read.clone());
            }
            let prefix = records.input_receipt();
            let replay = construction
                .prepare_scoped_receipts(&records, &prefix, [&incoming])
                .unwrap();
            assert!(!replay.receipt().source_members.contains_key(&shape_key));
            drop(replay);
            assert!(records.input_receipt().same_inputs(&prefix));

            // Freezing the same reader must preserve the issuer of the closed Shape.
            let (frozen, joined) = construction
                .freeze_scoped_receipts(&records, &prefix, [&incoming])
                .expect("freeze the checked Shape with its exact closing writer");
            frozen.authenticates(&joined).unwrap();
            // Metadata publishes the checked occurrence's accepted selection,
            // not a new lookup of its issuer's physical Shape.
            let mut exported = frozen.image_records().selected_values([], []).unwrap();
            exported.merge_selected(&prefix).unwrap();
            assert!(exported.same_inputs(&prefix));
            frozen.authenticates(&exported).unwrap();

            let mut other_writer = prefix.clone();
            other_writer.source_members.insert(
                content_key,
                SourceRead::Content(SourceContentReadReceipt {
                    publication: PublishedSourceMembers(Arc::new(content.0.as_ref().clone())),
                }),
            );
            assert!(matches!(
                exported.merge_selected(&other_writer),
                Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
            ));
            assert!(exported.same_inputs(&prefix));
            assert!(matches!(
                construction.prepare_scoped_receipts(&records, &other_writer, [&incoming]),
                Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
            ));
            records.aggregates.lock().unwrap().insert(
                aggregate,
                Arc::clone(image.aggregates().get(aggregate).unwrap()),
            );
            assert!(matches!(
                construction.prepare_scoped_receipts(&records, &prefix, [&incoming]),
                Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
            ));
        }
    }
}

#[test]
fn closed_enum_content_admits_empty_and_integer_members_without_replacing_the_image() {
    for kind in [AggregateKind::Enum, AggregateKind::EnumFlags] {
        for values in [&[][..], &[3_i64, 8][..]] {
            let owner = SemanticStoreOwner::new();
            let aggregate = source_enum(&owner, kind);
            let image = Arc::new(owner.snapshot());
            let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
            let records = construction.record_scope().unwrap();
            let Some(SourceContentRead::Pending(content_pending)) =
                records.source_content_read(aggregate).unwrap()
            else {
                panic!("enum content must await its publication");
            };
            assert!(content_pending.namespace().is_none());
            let constants = values
                .iter()
                .map(|&value| owner.intern_constant(crate::ConstantValue::Integer(value.into())))
                .collect::<Vec<_>>();
            let mut draft = owner
                .edit_source_members(aggregate, &records.input_receipt())
                .unwrap();
            draft.enum_members = enum_members(draft.source.unwrap(), &constants);
            draft.source_complete = true;
            let prepared = owner
                .prepare_closed_source_members(draft, &records.input_receipt())
                .unwrap_or_else(|refusal| panic!("closed enum: {:?}", refusal.reason));
            let SourceMemberPublication::ClosedMembers(content) = publish(&owner, prepared) else {
                panic!("closed enum content");
            };
            construction
                .prepare_source_content(&records, &content_pending, &content)
                .unwrap()
                .commit();
            assert!(matches!(
                records.source_content_read(aggregate).unwrap(),
                Some(SourceContentRead::Ready(_))
            ));
            let pending = records
                .source_content_pending_read(aggregate)
                .unwrap()
                .expect("admitted enum content has a parent read");
            assert!(pending.namespace().is_none());
            construction
                .prepare_source_content(&records, &pending, &content)
                .unwrap()
                .commit();
            let definition = records.aggregate_record(aggregate).unwrap();
            let actual = definition
                .enum_members()
                .unwrap()
                .members()
                .iter()
                .map(|member| records.constant_record(member.payload.value).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                values
                    .iter()
                    .map(|&value| Arc::new(crate::ConstantValue::Integer(value.into())))
                    .collect::<Vec<_>>()
            );
            let selected = records.input_receipt();
            for constant in constants {
                assert!(selected.constants.iter().any(|(id, _)| *id == constant));
            }
            assert!(!image.aggregates().get(aggregate).unwrap().source_complete);
            assert!(matches!(
                image.aggregates().get(aggregate).unwrap().enum_members,
                crate::EnumMemberPublication::Pending
            ));
        }
    }
}

#[test]
fn closed_enum_content_refuses_pending_member_values() {
    let owner = SemanticStoreOwner::new();
    let aggregate = source_enum(&owner, AggregateKind::Enum);
    let mut draft = owner
        .edit_source_members(aggregate, &owner.records().input_receipt())
        .unwrap();
    draft.enum_members = crate::EnumMemberPublication::Pending;
    draft.source_complete = true;
    let refusal = match owner.prepare_closed_source_members(draft, &owner.records().input_receipt())
    {
        Ok(_) => panic!("pending integer value must not publish completed content"),
        Err(refusal) => refusal,
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::PendingContent(aggregate)
    );
    assert!(matches!(
        owner
            .records()
            .aggregate_record(aggregate)
            .unwrap()
            .enum_members,
        crate::EnumMemberPublication::Pending
    ));
}

#[test]
fn enum_content_keeps_its_original_image_and_refuses_changed_completed_values() {
    let owner = SemanticStoreOwner::new();
    let aggregate = source_enum(&owner, AggregateKind::Enum);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    // The original image has only the declaration shell. A finalized reader
    // must not pin it or preempt the original Content demand below.
    assert!(records.finalized_aggregate_record(aggregate).is_none());
    let pending_receipt = records.input_receipt();
    assert!(!pending_receipt.contains_source_content(aggregate));
    assert!(
        pending_receipt
            .source_members
            .get(&SourceReadKey::ImageAggregate(aggregate))
            .is_none()
    );
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("original enum content request");
    };
    let initial_value = owner.intern_constant(crate::ConstantValue::Integer(17.into()));
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    draft.enum_members = enum_members(draft.source.unwrap(), &[initial_value]);
    draft.source_complete = true;
    let prepared = owner
        .prepare_closed_source_members(draft, &records.input_receipt())
        .unwrap_or_else(|refusal| panic!("initial enum content: {:?}", refusal.reason));
    let SourceMemberPublication::ClosedMembers(content) = publish(&owner, prepared) else {
        panic!("closed enum content");
    };
    let other_image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let other_records = other_image.record_scope().unwrap();
    assert!(matches!(
        other_image.prepare_source_content(&other_records, &pending, &content),
        Err(SemanticInputError::DifferentImage)
    ));
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    assert_eq!(
        content.enum_member_value("value_0").unwrap(),
        Some(initial_value)
    );
    let read = records.input_receipt();
    assert!(read.contains_source_content(aggregate));
    assert!(!read.aggregate_ids().any(|id| id == aggregate));
    assert!(
        read.source_members
            .get(&SourceReadKey::ImageAggregate(aggregate))
            .is_none()
    );
    let changed_value = owner.intern_constant(crate::ConstantValue::Integer(99.into()));
    let mut changed = owner
        .edit_source_members(aggregate, &owner.records().input_receipt())
        .unwrap();
    changed.enum_members = enum_members(changed.source.unwrap(), &[changed_value]);
    let refusal =
        match owner.prepare_closed_source_members(changed, &owner.records().input_receipt()) {
            Ok(_) => panic!("completed enum values cannot change under the same source identity"),
            Err(refusal) => refusal,
        };
    assert!(matches!(
        refusal.reason,
        SourceMemberPublicationError::Storage(ref storage) if matches!(storage.as_ref(), AggregateWriteError::Internal { aggregate: id, .. } if *id == aggregate)
    ));
    assert!(Arc::ptr_eq(
        &records.aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
    assert_eq!(
        records.constant_record(initial_value).as_deref(),
        Some(&crate::ConstantValue::Integer(17.into()))
    );
}

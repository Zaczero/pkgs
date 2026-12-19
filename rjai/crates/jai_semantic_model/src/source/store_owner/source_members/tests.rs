use jai_base::TextRange;

use super::*;
use crate::test_support::complete_empty_member_products;
use crate::{
    AggregateKind, AggregateMemberId, AggregateMemberLayout, AggregateMemberPath,
    AggregateMemberRecord, AggregateSourceId, FieldInitializationSpec, FieldSpec, FieldTypeSpec,
    MemberProductBuilder, PrimitiveType, SemanticInputError, SourceMemberPublicationError,
    TargetSpec, Type,
};

fn project_test_aggregate_records(
    owner: &SemanticStoreOwner,
    receipt: &SemanticInputReceipt,
) -> Result<BTreeMap<AggregateId, crate::aggregates::SelectedAggregateRecord>, SemanticInputError> {
    let state = owner.state.stores.lock().unwrap();
    selected_aggregate_records(receipt, &state.stores.aggregates)
}

fn constant_expression(
    spelling: &[u8],
    kind: crate::ConstantExpressionKind,
) -> crate::ConstantExpression {
    let owner = jai_base::UnitFingerprint::physical(
        "/source-member-test.jai",
        "test",
        "host",
        "source-member-test",
    );
    let origin =
        crate::source::private_source_origin(std::sync::Arc::from(spelling), None, owner, None);
    crate::ConstantExpression::new(
        crate::ConstantOperand::from_snapshot(origin, TextRange::new(0, spelling.len()))
            .expect("test expression spans its retained source"),
        kind,
    )
}

#[path = "tests/dependencies.rs"]
mod dependencies;
#[path = "tests/enum_values.rs"]
mod enum_values;
#[path = "tests/nominal_readiness.rs"]
mod nominal_readiness;

#[test]
fn member_facet_snapshots_share_until_a_distinct_facet_is_added() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let definition = owner.records().aggregate_record(aggregate).unwrap();
    let mut facets = MemberFacets::default();
    let key = MemberFacetKey::SupportingAggregate(aggregate);
    facets.insert_if_absent(
        key,
        MemberFacet::SupportingAggregate(Arc::clone(&definition)),
    );
    let retained = facets.clone();

    facets.insert_if_absent(
        key,
        MemberFacet::SupportingAggregate(Arc::clone(&definition)),
    );
    assert!(facets.0.ptr_eq(&retained.0));

    facets.insert_if_absent(
        MemberFacetKey::ProvisionalAggregate(aggregate),
        MemberFacet::ProvisionalAggregate(Arc::clone(&definition)),
    );
    assert!(!facets.0.ptr_eq(&retained.0));
    assert!(retained.provisional_aggregate(aggregate).is_none());
    assert!(Arc::ptr_eq(
        retained.supporting_aggregate(aggregate).unwrap(),
        &definition
    ));
    assert!(Arc::ptr_eq(
        facets.provisional_aggregate(aggregate).unwrap(),
        &definition
    ));
    assert!(
        std::ptr::eq(facets.facet(&key).unwrap(), retained.facet(&key).unwrap(),),
        "a distinct facet must not copy retained selection payloads"
    );
}

#[test]
fn image_constructions_share_source_facets_until_aggregate_revision_changes() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, member) = source_record(&owner);
    let records = owner.records();
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    set_field_type(
        &mut draft,
        1,
        owner.intern_type(Type::Primitive(PrimitiveType::S32)),
    );
    let (slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("source content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("source content product");
    };

    let mut counters = jai_base::BuildCounters::default();
    counters.with_active(|| {
        let first_image = Arc::new(owner.snapshot());
        let first = owner.construction_for_image(first_image).unwrap();
        // A non-aggregate store update must not rebuild source facets.
        owner.intern_type(Type::Primitive(PrimitiveType::U16));
        let second = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let SemanticConstructionBacking::Image {
            member_facets: first_shared,
            ..
        } = &first.backing
        else {
            panic!("image-backed construction");
        };
        let SemanticConstructionBacking::Image {
            member_facets: second_shared,
            ..
        } = &second.backing
        else {
            panic!("image-backed construction");
        };
        let first_facets = first_shared.lock().unwrap();
        let second_facets = second_shared.lock().unwrap();
        assert!(first_facets.0.ptr_eq(&second_facets.0));
        assert!(
            first_facets
                .source_content(aggregate)
                .is_some_and(|found| found.same_publication(&content))
        );
        drop(first_facets);
        drop(second_facets);

        // A changed aggregate revision gets a new facet set; the predecessor
        // construction continues to read its original publication.
        source_record_named(&owner, "Other", 64152, [
            (
                "first",
                owner.intern_type(Type::Primitive(PrimitiveType::S32)),
            ),
            (
                "second",
                owner.intern_type(Type::Primitive(PrimitiveType::S32)),
            ),
        ]);
        let third = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let SemanticConstructionBacking::Image {
            member_facets: third_facets,
            ..
        } = &third.backing
        else {
            panic!("image-backed construction");
        };
        let first_facets = first_shared.lock().unwrap();
        let third_facets = third_facets.lock().unwrap();
        assert!(!first_facets.0.ptr_eq(&third_facets.0));
        assert!(
            first_facets
                .source_content(aggregate)
                .is_some_and(|found| found.same_publication(&content))
        );
        assert!(
            third_facets
                .source_content(aggregate)
                .is_some_and(|found| found.same_publication(&content))
        );
    });
    let totals = |counter| {
        counters
            .snapshot()
            .buckets()
            .iter()
            .map(|bucket| bucket.values.get(counter))
            .sum::<u64>()
    };
    assert_eq!(totals(jai_base::BuildCounter::ImageConstructions), 3);
    assert_eq!(totals(jai_base::BuildCounter::SourceFacetBuilds), 2);
    assert_eq!(totals(jai_base::BuildCounter::SourceFacetEntries), 2);
}

#[test]
fn source_read_snapshots_keep_their_exact_selection_after_mutation() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let definition = owner.records().aggregate_record(aggregate).unwrap();
    let source = Arc::new(owner.snapshot());
    let mut reads = SourceReads::default();
    let key = SourceReadKey::ImageAggregate(aggregate);
    reads.insert(
        key,
        SourceRead::ImageAggregate(ImageAggregateRead {
            source: Arc::clone(&source),
            definition: Arc::clone(&definition),
        }),
    );
    let retained = reads.clone();
    assert!(Arc::ptr_eq(&reads.0, &retained.0));
    reads.remove(&key);
    assert!(!Arc::ptr_eq(&reads.0, &retained.0));
    assert!(reads.is_empty());
    let Some(SourceRead::ImageAggregate(read)) = retained.get(&key) else {
        panic!("retained image aggregate");
    };
    assert!(Arc::ptr_eq(&read.source, &source));
    assert!(Arc::ptr_eq(&read.definition, &definition));
}

#[test]
fn sealed_member_facets_share_until_construction_changes() {
    let owner = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let (aggregate, ty, _) = source_record(&owner);
    let selected = owner.records().selected_values([ty], []).unwrap();
    construction.admit_selected_values(&selected).unwrap();
    let records = construction.record_scope().unwrap();
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("late source namespace");
    };
    let SemanticConstructionBacking::Image { member_facets, .. } = &construction.backing else {
        panic!("expected image-backed construction");
    };
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let mut support = Vec::new();
    for i in 0..256 {
        let (id, ..) = source_record_named(&owner, &format!("Unrelated_{i}"), 68000 + i, [
            ("left", scalar),
            ("right", scalar),
        ]);
        let key = MemberFacetKey::SupportingAggregate(id);
        let definition = owner.records().aggregate_record(id).unwrap();
        member_facets
            .lock()
            .unwrap()
            .insert_if_absent(key, MemberFacet::SupportingAggregate(definition));
        support.push(key);
    }
    let first = construction.fork_for_image().unwrap().seal().unwrap();
    let second = construction.fork_for_image().unwrap().seal().unwrap();
    assert!(first.member_facets.0.ptr_eq(&second.member_facets.0));

    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let later = construction.fork_for_image().unwrap().seal().unwrap();
    assert!(first.member_facets.namespace(aggregate).is_none());
    assert!(second.member_facets.namespace(aggregate).is_none());
    assert!(
        later
            .member_facets
            .namespace(aggregate)
            .unwrap()
            .same_publication(&namespace)
    );
    assert!(!first.member_facets.0.ptr_eq(&later.member_facets.0));
    assert!(
        support.iter().all(|key| std::ptr::eq(
            first.member_facets.facet(key).unwrap(),
            later.member_facets.facet(key).unwrap(),
        )),
        "the admitted namespace must not copy unrelated frozen facets"
    );
    let detached = support
        .iter()
        .filter(|key| {
            !std::ptr::eq(
                first.member_facets.0.get(*key).unwrap(),
                later.member_facets.0.get(*key).unwrap(),
            )
        })
        .count();
    assert!(
        detached < support.len() / 2,
        "unrelated index paths must be shared"
    );
}

fn source_record(owner: &SemanticStoreOwner) -> (AggregateId, TypeId, AggregateMemberId) {
    let unknown = owner.intern_type(Type::Unknown {
        name: "Callback".into(),
    });
    let ready = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    source_record_named(owner, "Holder", 64151, [
        ("ready", ready),
        ("callback", unknown),
    ])
}

fn source_record_named(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
    fields: [(&str, TypeId); 2],
) -> (AggregateId, TypeId, AggregateMemberId) {
    source_record_named_with_exposure(
        owner,
        name,
        fingerprint,
        fields.map(|(name, ty)| (name, ty, crate::AggregateMemberExposure::Direct)),
    )
}

fn source_record_named_with_exposure(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
    fields: [(&str, TypeId, crate::AggregateMemberExposure); 2],
) -> (AggregateId, TypeId, AggregateMemberId) {
    let ready = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    let id = draft.id();
    let source = AggregateSourceId::new(64151, TextRange::new(0, 80));
    draft.set_source(source);
    draft.source_body_fingerprint = [37; 32];
    draft.source_complete = false;
    let mut product = crate::MemberProductBuilder::new();
    for (ordinal, (name, ty, exposure)) in fields.into_iter().enumerate() {
        let identity = AggregateMemberId {
            source,
            range: TextRange::new(10 + ordinal * 20, 20 + ordinal * 20),
            ordinal: ordinal as u32,
        };
        product
            .push(crate::AggregateMemberRecord::compiler_owned(
                identity,
                name.into(),
                crate::FieldSpec {
                    ty: crate::FieldTypeSpec::Known(ty),
                    initialization: crate::FieldInitializationSpec::ImplicitDefault,
                    union_tag: None.into(),
                    layout: crate::AggregateMemberLayout {
                        alignment: None,
                        placement: crate::AggregateMemberPlacement::Absent,
                    },
                    exposure,
                },
            ))
            .unwrap();
    }
    draft.set_template_fields(product.finish());
    complete_empty_member_products(draft.definition_mut());
    let tag = owner.intern_constant(crate::ConstantValue::Integer(17.into()));
    let mut associated = MemberProductBuilder::new();
    associated
        .push(AggregateMemberRecord::compiler_owned(
            AggregateMemberId {
                source,
                range: TextRange::new(70, 73),
                ordinal: 0,
            },
            "TAG".into(),
            crate::AggregateDeclaration {
                ty: crate::AggregateDeclarationType::Final(ready),
                value: crate::AggregateDeclarationValue::Constant(tag),
            },
        ))
        .unwrap();
    draft
        .definition_mut()
        .set_associated_declarations(associated.finish());
    let mut interface = MemberProductBuilder::new();
    interface
        .push(AggregateMemberRecord::compiler_owned(
            AggregateMemberId {
                source,
                range: TextRange::new(60, 68),
                ordinal: 0,
            },
            "Required".into(),
            crate::InterfaceRequirement { ty: ready },
        ))
        .unwrap();
    draft.definition_mut().interface_requirements =
        crate::InterfaceMemberPublication::Complete(interface.finish());
    let member = draft.definition().template_fields().unwrap().members()[1].identity;
    draft.publish(owner.records().input_receipt()).unwrap();
    let root = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    (id, root, member)
}

fn source_pair(
    owner: &SemanticStoreOwner,
) -> (AggregateId, TypeId, AggregateMemberId, AggregateMemberId) {
    let first_unknown = owner.intern_type(Type::Unknown {
        name: "Types.First_Type".into(),
    });
    let second_unknown = owner.intern_type(Type::Unknown {
        name: "Types.Second_Type".into(),
    });
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Pair".into(),
            source_fingerprint: 64153,
        })
        .unwrap();
    let aggregate = draft.id();
    let source = AggregateSourceId::new(64153, TextRange::new(0, 100));
    draft.set_source(source);
    draft.source_body_fingerprint = [38; 32];
    draft.source_complete = false;
    let mut fields = MemberProductBuilder::new();
    let first = AggregateMemberId {
        source,
        range: TextRange::new(20, 44),
        ordinal: 0,
    };
    let second = AggregateMemberId {
        source,
        range: TextRange::new(46, 72),
        ordinal: 1,
    };
    for (identity, name, ty) in [
        (first, "first", first_unknown),
        (second, "second", second_unknown),
    ] {
        fields
            .push(AggregateMemberRecord::compiler_owned(
                identity,
                name.into(),
                FieldSpec {
                    ty: FieldTypeSpec::Known(ty),
                    initialization: FieldInitializationSpec::ImplicitDefault,
                    union_tag: None.into(),
                    layout: AggregateMemberLayout {
                        alignment: None,
                        placement: crate::AggregateMemberPlacement::Absent,
                    },
                    exposure: crate::AggregateMemberExposure::Direct,
                },
            ))
            .unwrap();
    }
    draft.set_template_fields(fields.finish());
    complete_empty_member_products(draft.definition_mut());
    draft.publish(owner.records().input_receipt()).unwrap();
    let root = owner.intern_type(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    (aggregate, root, first, second)
}

fn set_field_type(draft: &mut AggregateWriteDraft, ordinal: usize, ty: TypeId) {
    let identity = draft.definition().template_fields().unwrap().members()[ordinal].identity;
    draft
        .definition_mut()
        .set_template_field_type(identity, ty)
        .unwrap();
}

fn set_field_layout(draft: &mut AggregateWriteDraft, name: &str, layout: AggregateMemberLayout) {
    let fields = draft.definition().template_fields().unwrap();
    let mut replacement = MemberProductBuilder::new();
    for record in fields.iter() {
        let mut record = record.clone();
        if record.name == name {
            record.payload.layout = layout.clone();
        }
        replacement.push(record).unwrap();
    }
    draft
        .definition_mut()
        .set_template_fields(replacement.finish());
}

fn source_layout_aggregate(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
    members: &[(&str, TypeId, AggregateMemberLayout)],
) -> (AggregateId, TypeId) {
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    let id = draft.id();
    let source = AggregateSourceId::new(fingerprint, TextRange::new(0, 100));
    draft.set_source(source);
    draft.source_body_fingerprint = [fingerprint as u8; 32];
    draft.source_complete = false;
    let mut product = MemberProductBuilder::new();
    for (ordinal, (name, ty, layout)) in members.iter().enumerate() {
        product
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source,
                    range: TextRange::new(10 + ordinal * 20, 20 + ordinal * 20),
                    ordinal: ordinal as u32,
                },
                (*name).into(),
                FieldSpec {
                    ty: FieldTypeSpec::Known(*ty),
                    initialization: FieldInitializationSpec::ImplicitDefault,
                    union_tag: None.into(),
                    layout: layout.clone(),
                    exposure: crate::AggregateMemberExposure::Direct,
                },
            ))
            .unwrap();
    }
    draft.set_template_fields(product.finish());
    draft.source_complete = draft.definition().field_records().is_ok_and(|fields| {
        fields.iter().all(|field| {
            !field.layout().placement.is_unresolved_authored()
                && field
                    .as_template()
                    .is_some_and(|field| match field.payload.ty {
                        FieldTypeSpec::Known(type_id) => {
                            crate::source::store_owner::source_member_type_is_captured(
                                &|id| owner.records().type_record(id),
                                type_id,
                            )
                        },
                        FieldTypeSpec::InferFromDefault(_) | FieldTypeSpec::AwaitingOwner => false,
                    })
        })
    });
    complete_empty_member_products(draft.definition_mut());
    draft.publish(owner.records().input_receipt()).unwrap();
    let ty = owner.intern_type(crate::Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    (id, ty)
}

fn source_layout_fixture(
    owner: &SemanticStoreOwner,
) -> (
    AggregateId,
    TypeId,
    AggregateId,
    TypeId,
    TypeId,
    TypeId,
    PublishedSourceNamespace,
) {
    let u32_type = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let pending_type = owner.intern_type(Type::Unknown {
        name: "Pending_Overlay_Field".into(),
    });
    let plain_layout = AggregateMemberLayout {
        alignment: None,
        placement: crate::AggregateMemberPlacement::Absent,
    };
    let (nested, nested_type) = source_layout_aggregate(owner, "Nested_Layout", 64161, &[
        ("head", u32_type, plain_layout.clone()),
        ("tail", u32_type, plain_layout.clone()),
    ]);
    let overlay_layout = AggregateMemberLayout {
        alignment: None,
        placement: crate::AggregateMemberPlacement::ResolvedSemantic {
            path: AggregateMemberPath {
                owner: 0,
                members: vec![jai_base::PlacementStep::Field(1)],
            },
            overlay: true,
        },
    };
    let (aggregate, aggregate_type) = source_layout_aggregate(owner, "Placed_Layout", 64162, &[
        ("anchor", nested_type, plain_layout.clone()),
        ("view", u32_type, overlay_layout),
        ("pending", pending_type, plain_layout),
    ]);
    let selected = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, &selected)
        .unwrap_or_else(|refusal| panic!("source namespace: {:?}", refusal.reason));
    let SourceMemberPublication::Namespace(namespace) = publish(owner, prepared) else {
        panic!("source namespace product");
    };
    (
        aggregate,
        aggregate_type,
        nested,
        nested_type,
        u32_type,
        u64_type,
        namespace,
    )
}

fn source_layout_inputs(
    owner: &SemanticStoreOwner,
    aggregate: AggregateId,
    nested_type: TypeId,
    placed_type: TypeId,
) -> (
    Box<AggregateWriteDraft>,
    SemanticInputReceipt,
    u64,
    u64,
    u64,
) {
    let records = owner.records();
    records
        .aggregate_record(aggregate)
        .expect("pin the source draft's own current content");
    let draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    let (offset, owner_size, placed_size) = {
        let source = owner
            .source_body_records(&records, &draft, BTreeMap::new())
            .unwrap();
        let target = TargetSpec::linux_x86_64();
        let mut layouts = crate::LayoutStore::new();
        let (offset, owner_size) = layouts
            .member_path_layout_source_body(
                &source,
                nested_type,
                &[jai_base::PlacementStep::Field(1)],
                &target,
            )
            .unwrap();
        let placed = layouts
            .layout_of_source_body(&source, placed_type, &target)
            .unwrap();
        let placed_size = layouts.get(placed).unwrap().size;
        (offset, owner_size, placed_size)
    };
    let selected = owner
        .source_body_input_receipt(&records, &draft)
        .unwrap_or_else(|error| panic!("source layout inputs: {error:?}"));
    (draft, selected, offset, owner_size, placed_size)
}

fn replace_nested_tail(owner: &SemanticStoreOwner, nested: AggregateId, ty: TypeId) {
    let records = owner.records();
    records
        .aggregate_record(nested)
        .expect("pin the nested aggregate being replaced");
    let mut replacement = records.aggregate_record(nested).unwrap().as_ref().clone();
    let identity = replacement.template_fields().unwrap().members()[1].identity;
    replacement.set_template_field_type(identity, ty).unwrap();
    owner
        .aggregates_mut()
        .restore(nested, Arc::new(replacement));
}

/// Inject an invalidation independently of normal completed-root publication.
fn restore_source_draft(owner: &SemanticStoreOwner, draft: Box<AggregateWriteDraft>) {
    let id = draft.id();
    let definition = Arc::new(draft.definition().clone());
    drop(draft);
    owner.aggregates_mut().restore(id, definition);
}

fn publish(
    owner: &SemanticStoreOwner,
    prepared: PreparedSourceMemberPublication,
) -> SourceMemberPublication {
    publish_construction(owner, prepared).0
}

fn publish_construction(
    owner: &SemanticStoreOwner,
    mut prepared: PreparedSourceMemberPublication,
) -> (SourceMemberPublication, Box<AggregateWriteDraft>) {
    let admitted = owner.admit_source_publication(&mut prepared).unwrap();
    let applied = admitted.apply();
    let publication = applied.publication();
    applied.release();
    (publication, prepared.into_draft())
}

fn close_namespace(
    owner: &SemanticStoreOwner,
    aggregate: AggregateId,
    selected: &SemanticInputReceipt,
) -> PublishedSourceNamespace {
    let draft = owner.edit_source_members(aggregate, selected).unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, selected)
        .unwrap_or_else(|refusal| panic!("source namespace preparation: {:?}", refusal.reason));
    let SourceMemberPublication::Namespace(namespace) = publish(owner, prepared) else {
        panic!("source namespace product");
    };
    namespace
}

fn publish_source_slot(
    owner: &SemanticStoreOwner,
    draft: Box<AggregateWriteDraft>,
    namespace: &PublishedSourceNamespace,
    member: AggregateMemberId,
    selected: &SemanticInputReceipt,
) -> (PublishedSourceMember, Box<AggregateWriteDraft>) {
    let prepared = owner
        .prepare_source_member_slot(draft, namespace, member, selected)
        .unwrap_or_else(|refusal| panic!("source member slot: {:?}", refusal.reason));
    let (SourceMemberPublication::Slot(slot), draft) = publish_construction(owner, prepared) else {
        panic!("source member slot publication");
    };
    (slot, draft)
}

#[test]
fn diagnostic_type_rendering_does_not_pin_a_pending_shape() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let pointer = owner.intern_type(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &inputs);
    let before_shape = Arc::new(owner.snapshot());
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    set_field_type(&mut draft, 1, scalar);
    let (_slot, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &inputs);
    let shape = draft.seal_source_member_shape(ty, &inputs).unwrap();
    let shape_receipt = shape.read_receipt();
    let construction = owner.construction_for_image(before_shape).unwrap();

    // A real read of the older aggregate still prevents replacing its record.
    let pinning = construction.record_scope().unwrap();
    let older = pinning.aggregate_record(aggregate).unwrap();
    assert!(!Arc::ptr_eq(&older, shape.definition()));
    assert!(matches!(
        construction.prepare_scoped_receipts(&pinning, &pinning.input_receipt(), [&shape_receipt]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));

    let scope = construction.record_scope().unwrap();
    let observation = scope.begin_observation();
    let records = scope.observing(&observation).unwrap();
    let before = records.input_receipt();
    let observed_before = records.observed_input_receipt().unwrap();
    assert_eq!(
        crate::type_to_diagnostic_string_with_records(&records, pointer).as_deref(),
        Some("*Holder")
    );
    assert!(before.same_inputs(&records.input_receipt()));
    assert!(observed_before.same_inputs(&records.observed_input_receipt().unwrap()));

    construction
        .prepare_scoped_receipts(&records, &before, [&shape_receipt])
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &records.aggregate_record(aggregate).unwrap(),
        shape.definition()
    ));
}

#[test]
fn layout_projection_requires_the_shape_closed_by_ordinary_source_content() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &inputs);
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    set_field_type(&mut draft, 1, scalar);
    let (slot, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &inputs);
    let selected_namespace = draft.selected_member_namespace(ty, &inputs).unwrap();
    let selected_inputs = owner.records().selected_values([scalar], []).unwrap();
    let field = owner
        .select_member_type(&selected_namespace, member, Some(scalar), [
            &selected_inputs,
        ])
        .unwrap();
    let header_shape = owner
        .complete_member_namespace(&selected_namespace, std::slice::from_ref(&field), [
            &selected_inputs,
        ])
        .unwrap();
    let shape = draft.seal_source_member_shape(ty, &inputs).unwrap();
    let composed = owner
        .compose_member_shape(&shape)
        .unwrap()
        .finish([&inputs])
        .unwrap();
    let array = owner.intern_type(Type::FixedArray {
        element: ty,
        length: 2,
    });
    let procedure = owner.intern_type(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![ty],
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: crate::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let pending_receiver = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    pending_receiver
        .admit_selected_member_shape(&shape)
        .unwrap();
    let selected = pending_receiver.records().input_receipt();
    let placed = pending_receiver.freeze_selected(&selected).unwrap();
    let layout = placed.placed_value_layout_receipt(aggregate).unwrap();
    let data = placed
        .project_placed_value_data(&owner, &layout, [array], [])
        .unwrap();
    assert_eq!(data.concrete_aggregate_ids().collect::<Vec<_>>(), [
        aggregate
    ]);
    assert!(data.receipt().aggregates.is_empty());
    assert!(Arc::ptr_eq(
        &data.records().aggregate_record(aggregate).unwrap(),
        shape.definition(),
    ));
    let signature = placed
        .image_records()
        .selected_values([procedure], [])
        .unwrap();
    let stored_procedure = placed
        .project_placed_value_data(&owner, &signature, [procedure], [])
        .unwrap();
    assert!(stored_procedure.concrete_aggregate_ids().next().is_none());
    assert!(stored_procedure.records().type_record(ty).is_some());
    let preflight = pending_receiver.record_scope().unwrap();
    let before_preflight = preflight.input_receipt();
    assert!(matches!(
        preflight.closed_source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Pending(pending)) if pending.aggregate_id() == aggregate
    ));
    assert!(before_preflight.same_inputs(&preflight.input_receipt()));
    draft.definition_mut().source_complete = true;
    let replacement = draft.selected_member_shape(ty, &inputs).unwrap();
    assert!(
        shape
            .definition()
            .same_member_shape(replacement.definition())
    );
    assert!(!Arc::ptr_eq(shape.definition(), replacement.definition()));
    let prepared = owner
        .prepare_source_members(draft, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("source content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("actual committed source Content");
    };
    let Some(SourceContentRead::Ready(type_ready)) =
        preflight.source_content_read(aggregate).unwrap()
    else {
        panic!("the ordinary read may expose the selected Shape")
    };
    assert!(!content.retains_committed_record(&type_ready));
    let Some(SourceContentRead::Pending(pending)) =
        preflight.closed_source_content_read(aggregate).unwrap()
    else {
        panic!("closed read must still select the original Content")
    };
    let admitted = pending_receiver
        .prepare_source_content(&preflight, &pending, &content)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Ready(record)) =
        preflight.closed_source_content_read(aggregate).unwrap()
    else {
        panic!("closed read must now return the admitted record")
    };
    assert!(Arc::ptr_eq(&admitted, &record));
    assert!(content.retains_committed_record(&record));
    // The field Header carries selected-namespace proof. Project it through
    // the exact Shape allocation closed by this Content, not a new record.
    let closed_shape = header_shape
        .clone()
        .with_test_record(Arc::clone(shape.definition()));
    assert!(content.closes_shape(&closed_shape));
    let projection = preflight
        .selected_final_content_field(&closed_shape, crate::ContentFieldProof::Selected(&field))
        .unwrap()
        .expect("an issued Shape closed by Content projects that final Content");
    assert!(projection.contains_source_content(aggregate));
    assert!(
        !projection
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    let (outer, outer_ty, _) = source_record_named(&owner, "Consumer", 64152, [
        ("dependency", ty),
        ("value", scalar),
    ]);
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    assert!(matches!(
        construction
            .records()
            .source_content_read(aggregate)
            .unwrap(),
        Some(SourceContentRead::Ready(_))
    ));
    let records = construction.records();
    // Model the product Shape backed by the exact final Content allocation.
    let final_shape = header_shape
        .clone()
        .with_test_record(Arc::clone(content.definition()));
    let projected = records
        .selected_final_content_field(&final_shape, crate::ContentFieldProof::Selected(&field))
        .unwrap()
        .unwrap();
    assert!(projected.contains_source_content(aggregate));
    assert!(
        !projected
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    let distinct = header_shape.with_test_record(Arc::new(content.definition().as_ref().clone()));
    assert!(
        matches!(records.selected_final_content_field(&distinct, crate::ContentFieldProof::Selected(&field)), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    // A Shape issued through a namespace must prove the field through it.
    assert!(matches!(
        records.selected_final_content_field(
            &final_shape,
            crate::ContentFieldProof::AuthoredSource {
                member: field.member(),
                ty,
            },
        ),
        Err(SemanticInputError::DifferentOwner)
    ));
    let content_read = construction.records().input_receipt();
    let literal = construction.records();
    for _ in 0..2 {
        assert!(matches!(literal.selected_content_for_member_shape(&shape),
            Ok(Some(definition)) if Arc::ptr_eq(&definition, content.definition())));
    }
    assert!(
        matches!(literal.selected_content_for_member_shape(&replacement),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    assert!(content_read.same_inputs(&literal.input_receipt()));
    // The construction has a lexical namespace for checking, but the selected
    // reader observed only committed Content for the physical layout.
    let ambient = owner.construction_for_image(Arc::clone(&image)).unwrap();
    ambient
        .admit_selected_member_namespace(&selected_namespace)
        .unwrap();
    let selected_content = ambient.freeze_selected(&content_read).unwrap();
    let physical = selected_content.image_records().for_body_layout();
    assert!(Arc::ptr_eq(
        &physical.aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
    let (layout, dependencies) = physical
        .retained_layout_dependencies(aggregate)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&layout, content.definition()));
    assert_eq!(
        dependencies,
        content
            .definition()
            .source_content_type_dependencies()
            .unwrap()
    );
    let lexical_only = ambient.freeze_selected(&ambient.input_receipt()).unwrap();
    assert!(!Arc::ptr_eq(
        &lexical_only
            .image_records()
            .aggregate_record(aggregate)
            .unwrap(),
        content.definition()
    ));

    let joined = |shape: &super::super::SelectedMemberShape| {
        let mut receipt = content_read.clone();
        let shape_reader = owner.construction_for_image(Arc::clone(&image)).unwrap();
        let shape_read = shape_reader.admit_selected_member_shape(shape).unwrap();
        receipt.merge_selected(&shape_read).unwrap();
        assert!(
            receipt
                .source_members
                .contains_key(&SourceReadKey::SelectedShape(aggregate))
        );
        assert!(
            receipt
                .source_members
                .contains_key(&SourceReadKey::Content(aggregate))
        );
        receipt
    };
    let original = joined(&shape);
    let records = project_test_aggregate_records(&owner, &original).unwrap();
    assert!(matches!(records.get(&aggregate),
        Some(crate::aggregates::SelectedAggregateRecord::Content(actual))
            if actual.same_publication(&content)));
    assert!(
        matches!(project_test_aggregate_records(&owner, &joined(&replacement)),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );

    // The outer issuer selected the exact pair. Its receiver has independently
    // pinned Content and must not be told to select the predecessor again.
    let mut writer = owner.edit_source_members(outer, &inputs).unwrap();
    let outer_shape = writer.selected_member_shape(outer_ty, &original).unwrap();
    assert!(outer_shape.selected_inputs()[0].same_inputs(&original));
    let normalized = construction
        .admit_selected_member_shape(&outer_shape)
        .unwrap();
    assert!(normalized.contains_source_content(aggregate));
    assert!(
        !normalized
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    let repeated = construction
        .admit_selected_member_shape(&outer_shape)
        .unwrap();
    assert!(normalized.same_inputs(&repeated));
    assert!(
        matches!(construction.records().source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, content.definition()))
    );
    assert!(
        matches!(construction.admit_selected_values(&replacement.read_receipt()),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );

    // Direct Shape selection remains available to its own reader. When that
    // construction receives another body's physical closure, it must verify
    // the closure against the distinct, already-recorded Content.
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    receiver.admit_selected_member_shape(&shape).unwrap();
    let receiving = receiver.records();
    assert!(matches!(receiving.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, content.definition())));
    let before = receiving.input_receipt();
    for _ in 0..2 {
        assert!(matches!(receiving.aggregate_record(aggregate),
            Some(definition) if Arc::ptr_eq(&definition, content.definition())));
    }
    assert!(before.same_inputs(&receiving.input_receipt()));
    // Admission supplies the Shape facet but does not record a read of it.
    // Extend an image that actually carries the two independent observations.
    let mut baseline = before.clone();
    baseline.merge_selected(&original).unwrap();
    assert!(
        baseline
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    let frozen = receiver.freeze_selected(&baseline).unwrap();
    let (extended, receipt) = frozen
        .extend_selected(&owner, &baseline, [scalar], [])
        .unwrap();
    extended.image_records().authenticates(&receipt).unwrap();
    assert!(receipt.contains_source_content(aggregate));
    assert!(
        receipt
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    assert!(
        matches!(frozen.extend_selected(&owner, &baseline, [scalar], [&replacement.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    for _ in 0..2 {
        let admission = receiver
            .prepare_scoped_receipts(&receiving, &baseline, [&receipt])
            .unwrap();
        assert!(!admission.receipt().contains_source_content(aggregate));
        let observed = admission.observed_receipt().unwrap();
        let content_key = SourceReadKey::Content(aggregate);
        let child_content = receipt.source_members.get(&content_key).unwrap();
        assert!(observed.source_members[&content_key].same_facet(child_content));
        admission.commit();
    }
    assert!(
        matches!(receiver.prepare_scoped_receipts(&receiving, &baseline, [&replacement.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    assert!(before.same_inputs(&receiving.input_receipt()));
    let (_, still_retained, roots_only) = frozen
        .extend_selected_observing(&owner, &baseline, [scalar], [])
        .unwrap();
    assert!(still_retained.contains_source_content(aggregate));
    let roots_only = roots_only.unwrap();
    assert!(!roots_only.contains_source_content(aggregate));
    assert!(roots_only.type_ids().any(|id| id == scalar));
    let observation = receiving.begin_observation();
    assert!(
        receiver
            .record_scope()
            .unwrap()
            .observing(&observation)
            .is_err()
    );
    let observing = receiving.observing(&observation).unwrap();
    assert!(observing.input_receipt().same_inputs(&before));
    assert!(
        !observing
            .observed_input_receipt()
            .unwrap()
            .contains_source_content(aggregate)
    );
    assert!(
        matches!(observing.fork().selected_content_for_member_shape(&shape),
        Ok(Some(definition)) if Arc::ptr_eq(&definition, content.definition()))
    );
    assert!(
        observing
            .observed_input_receipt()
            .unwrap()
            .contains_source_content(aggregate)
    );
    assert!(receiving.input_receipt().same_inputs(&before));

    // Resuming the frozen receipt retains the typed Content but not its
    // redundant whole-record pin. The same original pair must still replay.
    let resumed = frozen.fork_for_construction(&owner).unwrap();
    let resumed_records = resumed.records();
    assert!(
        resumed_records
            .aggregates
            .lock()
            .unwrap()
            .get(&aggregate)
            .is_none()
    );
    let resumed_input = resumed_records.input_receipt();
    for _ in 0..2 {
        assert!(
            matches!(resumed_records.selected_content_for_member_shape(&shape),
            Ok(Some(definition)) if Arc::ptr_eq(&definition, content.definition()))
        );
    }
    assert!(
        matches!(resumed_records.selected_content_for_member_shape(&replacement),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    assert!(resumed_input.same_inputs(&resumed_records.input_receipt()));
    for _ in 0..2 {
        resumed
            .prepare_scoped_receipts(&resumed_records, &baseline, [&receipt])
            .unwrap()
            .commit();
    }
    assert!(matches!(
        resumed.prepare_scoped_receipts(&resumed_records, &baseline, [&replacement.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    let Some(SourceContentRead::NamespacePending(pending)) =
        receiving.source_content_read(outer).unwrap()
    else {
        panic!("receiver has not admitted the outer body");
    };
    writer.source_complete = true;
    let prepared = owner
        .prepare_closed_source_members(writer, &original)
        .unwrap_or_else(|refusal| panic!("outer content publication: {:?}", refusal.reason));
    let SourceMemberPublication::ClosedMembers(outer_content) = publish(&owner, prepared) else {
        panic!("actual committed outer body");
    };
    receiver
        .prepare_source_namespace(&receiving, &pending, outer_content.namespace())
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = receiving.source_content_read(outer).unwrap()
    else {
        panic!("receiver still needs the outer Content");
    };
    let returned = receiver
        .prepare_source_content(&receiving, &pending, &outer_content)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(&returned, outer_content.definition()));

    let lexical = construction.freeze_selected(&content_read).unwrap();
    let mut completed = composed.definition().as_ref().clone();
    completed.source_complete = true;
    let proof = std::cell::OnceCell::new();
    owner
        .publish_composed_members(
            &composed,
            Arc::new(completed),
            || Ok::<_, ()>(()),
            |completed, _| proof.set(completed).unwrap(),
        )
        .unwrap();
    let proof = proof.get().unwrap();
    assert!(!proof.authenticates_reflection_successor(content.definition(), proof.definition()));
    assert!(lexical.authenticates_composed_reflection(
        proof,
        content.definition(),
        proof.definition()
    ));
    assert!(!lexical.authenticates_composed_reflection(
        proof,
        &Arc::new(content.definition().as_ref().clone()),
        proof.definition()
    ));
    let reflected = lexical
        .fork_for_composed_reflection(&owner, &content_read, proof)
        .unwrap();
    assert!(Arc::ptr_eq(
        &reflected.records().aggregate_record(aggregate).unwrap(),
        proof.definition()
    ));
    assert!(Arc::ptr_eq(
        &lexical.image_records().aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
}

#[test]
fn content_admission_keeps_a_nested_shape_closed_by_the_receiver_as_provenance() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &inputs);
    let mut writer = owner.edit_source_members(aggregate, &inputs).unwrap();
    set_field_type(&mut writer, 1, scalar);
    let (slot, mut writer) = publish_source_slot(&owner, writer, &namespace, member, &inputs);
    let shape = writer.seal_source_member_shape(ty, &inputs).unwrap();
    writer.definition_mut().source_complete = true;
    let other_shape = writer.selected_member_shape(ty, &inputs).unwrap();
    assert!(
        shape
            .definition()
            .same_member_shape(other_shape.definition())
    );
    assert!(!Arc::ptr_eq(shape.definition(), other_shape.definition()));
    let prepared = owner
        .prepare_source_members(writer, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("inner publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(inner) = publish(&owner, prepared) else {
        panic!("expected committed inner Content");
    };

    let fields = [("first", scalar), ("second", scalar)];
    let (outer, ..) = source_record_named(&owner, "Outer", 64172, fields);
    let (other, ..) = source_record_named(&owner, "Other", 64173, fields);
    let image = Arc::new(owner.snapshot());
    let receiver = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let records = receiver.records();
    assert!(matches!(records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, inner.definition())));
    let baseline = records.input_receipt();
    let shape_key = SourceReadKey::SelectedShape(aggregate);
    assert!(!baseline.source_members.contains_key(&shape_key));
    let publish_outer = |id, shape: &super::super::SelectedMemberShape| {
        let mut writer = owner.edit_source_members(id, &inputs).unwrap();
        writer.definition_mut().source_complete = true;
        let prepared = owner
            .prepare_closed_source_members(writer, &shape.read_receipt())
            .unwrap_or_else(|refusal| panic!("outer publication: {:?}", refusal.reason));
        let SourceMemberPublication::ClosedMembers(content) = publish(&owner, prepared) else {
            panic!("expected committed outer Content");
        };
        assert!(
            matches!(content.selected_inputs().source_members.get(&shape_key),
            Some(SourceRead::SelectedShape(actual)) if Arc::ptr_eq(actual.definition(), shape.definition()))
        );
        content
    };
    let original = publish_outer(outer, &shape);
    let replacement = publish_outer(other, &other_shape);
    for (id, publication) in [(other, &replacement), (outer, &original)] {
        let Some(SourceContentRead::NamespacePending(pending)) =
            records.closed_source_content_read(id).unwrap()
        else {
            panic!("outer source namespace must still be pending");
        };
        receiver
            .prepare_source_namespace(&records, &pending, publication.namespace())
            .unwrap()
            .commit();
    }
    let pending = |id| match records.closed_source_content_read(id).unwrap() {
        Some(SourceContentRead::Pending(pending)) => pending,
        _ => panic!("outer Content must still be pending"),
    };
    let before = records.input_receipt();
    assert!(
        matches!(receiver.prepare_source_content(&records, &pending(other), &replacement),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    assert!(before.same_inputs(&records.input_receipt()));
    pending(other);
    assert!(
        matches!(receiver.prepare_scoped_receipts(&records, &before, [&shape.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );

    let ready = receiver
        .prepare_source_content(&records, &pending(outer), &original)
        .unwrap();
    assert!(!ready.receipt().source_members.contains_key(&shape_key));
    assert!(Arc::ptr_eq(&ready.commit(), original.definition()));
    let selected = records.input_receipt();
    assert!(selected.contains_source_content(aggregate));
    assert!(selected.contains_source_content(outer));
    assert!(!selected.source_members.contains_key(&shape_key));

    let frozen = receiver.freeze_selected(&selected).unwrap();
    // Another checked body can carry the exact original Shape rather than
    // the receiver's committed Content. Extending the frozen prefix must
    // authenticate that pairing without selecting the Shape as physical data.
    let (scoped, scoped_inputs) = receiver
        .freeze_scoped_receipts(&records, &selected, [&shape.read_receipt()])
        .unwrap();
    scoped.authenticates(&scoped_inputs).unwrap();
    assert!(scoped_inputs.contains_source_content(aggregate));
    assert!(!scoped_inputs.source_members.contains_key(&shape_key));
    assert!(Arc::ptr_eq(
        &scoped.image_records().aggregate_record(aggregate).unwrap(),
        inner.definition(),
    ));
    assert!(matches!(
        receiver.freeze_scoped_receipts(&records, &selected, [&other_shape.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    let (with_child, with_child_inputs) = frozen
        .extend_selected(&owner, &selected, [], [&shape.read_receipt()])
        .unwrap();
    with_child.authenticates(&with_child_inputs).unwrap();
    assert!(with_child_inputs.contains_source_content(aggregate));
    assert!(!with_child_inputs.source_members.contains_key(&shape_key));
    assert!(Arc::ptr_eq(
        &with_child
            .image_records()
            .aggregate_record(aggregate)
            .unwrap(),
        inner.definition(),
    ));
    assert!(matches!(
        frozen.extend_selected(&owner, &selected, [], [&other_shape.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));

    let replay = owner.construction_for_image(image).unwrap();
    let replayed = replay
        .prepare_selected_receipts([&selected])
        .unwrap()
        .commit();
    assert!(!replayed.source_members.contains_key(&shape_key));
    let (extended, extended_inputs) = frozen
        .extend_selected(&owner, &selected, [scalar], [&replayed])
        .unwrap();
    extended.authenticates(&extended_inputs).unwrap();
    assert!(!extended_inputs.source_members.contains_key(&shape_key));
    assert!(
        original
            .selected_inputs()
            .source_members
            .contains_key(&shape_key)
    );
}

#[test]
fn frozen_content_authenticates_exact_lexical_shape_and_namespace() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &inputs);
    let mut writer = owner.edit_source_members(aggregate, &inputs).unwrap();
    set_field_type(&mut writer, 1, scalar);
    let (slot, mut writer) = publish_source_slot(&owner, writer, &namespace, member, &inputs);
    let lexical_namespace = writer.selected_member_namespace(ty, &inputs).unwrap();
    let mut lexical_inputs = inputs.clone();
    lexical_inputs
        .merge_selected(&lexical_namespace.read_receipt())
        .unwrap();
    let shape = writer
        .seal_source_member_shape(ty, &lexical_inputs)
        .unwrap();
    assert!(shape.uses_namespace(&lexical_namespace));
    writer.definition_mut().source_complete = true;
    let unrelated_namespace = writer.selected_member_namespace(ty, &inputs).unwrap();
    assert!(!shape.uses_namespace(&unrelated_namespace));
    let other_shape = writer.selected_member_shape(ty, &inputs).unwrap();
    assert!(
        shape
            .definition()
            .same_member_shape(other_shape.definition())
    );
    assert!(!Arc::ptr_eq(shape.definition(), other_shape.definition()));
    let prepared = owner
        .prepare_source_members(writer, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("inner publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(inner) = publish(&owner, prepared) else {
        panic!("expected committed inner Content");
    };

    let receiver = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = receiver.records();
    assert!(matches!(records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, inner.definition())));
    let selected = records.input_receipt();
    assert!(selected.contains_source_content(aggregate));
    let shape_key = SourceReadKey::SelectedShape(aggregate);

    let mut frozen = receiver.freeze_selected(&selected).unwrap();
    // The valid frozen prefix need not carry a standalone Shape facet. Its
    // committed Content is the writer's proof, as on the original startup.
    let facets = &mut Arc::make_mut(&mut frozen.member_facets).0;
    facets.remove(&MemberFacetKey::SelectedShape(aggregate));
    facets.remove(&MemberFacetKey::SelectedNamespace(aggregate));
    assert!(frozen.member_facets.selected_shape(aggregate).is_none());
    assert!(frozen.member_facets.selected_namespace(aggregate).is_none());
    frozen.authenticates(&selected).unwrap();
    // Another checked body can carry the exact original Shape rather than
    // the receiver's committed Content. Extending the frozen prefix must
    // authenticate that pairing without selecting the Shape as physical data.
    let mut child = shape.read_receipt();
    child
        .merge_selected(&lexical_namespace.read_receipt())
        .unwrap();
    let (with_child, with_child_inputs, observed) = frozen
        .extend_selected_observing(&owner, &selected, [], [&child])
        .unwrap();
    let namespace_key = SourceReadKey::SelectedNamespace(aggregate);
    let observed = observed.unwrap();
    assert!(
        observed
            .source_members
            .get(&shape_key)
            .unwrap()
            .same_facet(child.source_members.get(&shape_key).unwrap())
    );
    assert!(
        observed
            .source_members
            .get(&namespace_key)
            .unwrap()
            .same_facet(child.source_members.get(&namespace_key).unwrap())
    );
    assert!(
        !with_child_inputs
            .source_members
            .contains_key(&namespace_key)
    );
    let mut unrelated_child = shape.read_receipt();
    unrelated_child
        .merge_selected(&unrelated_namespace.read_receipt())
        .unwrap();
    assert!(matches!(
        frozen.extend_selected(&owner, &selected, [], [&unrelated_child]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    with_child.authenticates(&with_child_inputs).unwrap();
    assert!(with_child_inputs.contains_source_content(aggregate));
    assert!(!with_child_inputs.source_members.contains_key(&shape_key));
    assert!(Arc::ptr_eq(
        &with_child
            .image_records()
            .aggregate_record(aggregate)
            .unwrap(),
        inner.definition(),
    ));
    assert!(matches!(
        frozen.extend_selected(&owner, &selected, [], [&other_shape.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
}

#[test]
fn scoped_join_replays_the_pinned_lexical_shape_and_its_closing_content() {
    let owner = SemanticStoreOwner::new();
    let (id, ty, member) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, id, &inputs);
    let mut writer = owner.edit_source_members(id, &inputs).unwrap();
    set_field_type(&mut writer, 1, scalar);
    let (slot, writer) = publish_source_slot(&owner, writer, &namespace, member, &inputs);
    let abandoned = writer.selected_member_shape(ty, &inputs).unwrap();
    let abandoned_names = writer.selected_member_namespace(ty, &inputs).unwrap();
    drop(writer);
    let mut writer = owner.edit_source_members(id, &inputs).unwrap();
    let names = writer.selected_member_namespace(ty, &inputs).unwrap();
    let shape = writer
        .seal_source_member_shape(ty, &names.read_receipt())
        .unwrap();
    assert!(Arc::ptr_eq(shape.definition(), abandoned.definition()));
    assert!(shape.uses_namespace(&names));
    writer.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(writer, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("source Content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("expected committed Content");
    };
    assert!(content.closes_shape(&shape));
    assert!(!content.closes_shape(&abandoned));
    assert!(!Arc::ptr_eq(shape.definition(), content.definition()));

    let reader = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let lexical = reader.admit_selected_member_shape(&shape).unwrap();
    let records = reader.records();
    assert!(matches!(records.source_content_read(id).unwrap(),
        Some(SourceContentRead::Ready(actual)) if Arc::ptr_eq(&actual, content.definition())));
    let content_only = records.input_receipt();
    let mut selection = content_only.clone();
    selection.merge_selected(&lexical).unwrap();
    assert!(selection.observes_selected_member_namespace(&names));
    assert!(selection.observes_selected_member_shape(&shape));
    assert!(selection.contains_source_content(id));
    assert!(!selection.aggregate_ids().any(|whole| whole == id));

    // The operation has not yet observed these inputs; its scope inherited the
    // three independent pins. An empty observation prefix must not erase them.
    let frozen = reader.freeze_selected(&selection).unwrap();
    let scope = reader
        .resume_selected_record_scope(&frozen, &selection)
        .unwrap();
    let prefix = reader.record_scope().unwrap().input_receipt();
    let independent = frozen.fork_for_construction(&owner).unwrap();
    assert!(matches!(independent.prepare_selected_values(&selection),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id));
    // Both proofs belong to the same original operand. An earlier input's
    // Content cannot fill a later Shape's missing writer.
    assert!(
        matches!(reader.prepare_scoped_receipts(&scope, &prefix, [&content_only, &lexical]),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
    );
    let shape_key = SourceReadKey::SelectedShape(id);
    for (key, wrong) in [
        (shape_key, SourceRead::SelectedShape(abandoned.clone())),
        (
            SourceReadKey::SelectedNamespace(id),
            SourceRead::SelectedNamespace(abandoned_names),
        ),
    ] {
        let mut crossed = selection.clone();
        crossed.source_members.insert(key, wrong);
        assert!(
            matches!(reader.prepare_scoped_receipts(&scope, &prefix, [&crossed]),
            Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
        );
    }
    // Neither side may lend its writer to the other's equal Shape allocation.
    let wrong_receiver = reader
        .resume_selected_record_scope(&frozen, &selection)
        .unwrap();
    wrong_receiver
        .aggregates
        .lock()
        .unwrap()
        .source
        .insert(shape_key, SourceRead::SelectedShape(abandoned));
    assert!(
        matches!(reader.prepare_scoped_receipts(&wrong_receiver, &prefix, [&selection]),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
    );
    let whole = reader
        .resume_selected_record_scope(&frozen, &selection)
        .unwrap();
    whole
        .aggregates
        .lock()
        .unwrap()
        .insert(id, Arc::new((**content.definition()).clone()));
    assert!(
        matches!(reader.prepare_scoped_receipts(&whole, &prefix, [&selection]),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
    );
    let only_content = reader.freeze_selected(&content_only).unwrap();
    let no_shape = reader
        .resume_selected_record_scope(&only_content, &content_only)
        .unwrap();
    assert!(
        matches!(reader.prepare_scoped_receipts(&no_shape, &prefix, [&selection]),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
    );

    let admitted = reader
        .prepare_scoped_receipts(&scope, &prefix, [&selection])
        .unwrap()
        .commit();
    for (key, original) in &selection.source_members {
        assert!(
            admitted
                .source_members
                .get(key)
                .is_some_and(|read| original.same_facet(read))
        );
    }
    assert!(!admitted.aggregate_ids().any(|whole| whole == id));
}

#[test]
fn executable_layout_uses_content_that_closed_its_exact_shape() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &inputs);
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    set_field_type(&mut draft, 1, scalar);
    let (slot, draft) = publish_source_slot(&owner, draft, &namespace, member, &inputs);
    let abandoned = draft.selected_member_shape(ty, &inputs).unwrap();
    drop(draft);
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    let shape = draft.seal_source_member_shape(ty, &inputs).unwrap();
    assert!(Arc::ptr_eq(shape.definition(), abandoned.definition()));
    assert!(!shape.same_issuance(&abandoned));
    let emit = |shape: &super::super::SelectedMemberShape| {
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let admitted = construction.admit_selected_member_shape(shape).unwrap();
        let image = construction.freeze_selected(&admitted).unwrap();
        let selected = image.image_records().selected_values([], []).unwrap();
        Arc::new(
            image
                .project_emitted_body_data(
                    &owner,
                    &selected,
                    [ty],
                    [],
                    BTreeSet::from([ty]),
                    BTreeSet::new(),
                )
                .unwrap(),
        )
    };
    let body = emit(&shape);
    let abandoned_body = emit(&abandoned);
    assert!(Arc::ptr_eq(
        &body.records().aggregate_record(aggregate).unwrap(),
        shape.definition()
    ));
    assert!(!shape.definition().source_complete);
    draft.definition_mut().source_complete = true;
    let lookalike = draft.selected_member_shape(ty, &inputs).unwrap();
    let other_body = emit(&lookalike);
    let prepared = owner
        .prepare_source_members(draft, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("source content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("committed source Content");
    };
    assert!(content.closes_shape(&shape));
    assert!(!content.closes_shape(&abandoned));
    assert!(!content.closes_shape(&lookalike));
    let entry = Arc::new(owner.snapshot());
    let receiver = owner.construction_for_image(Arc::clone(&entry)).unwrap();
    let scope = receiver.records();
    assert!(matches!(scope.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, content.definition())));
    let selected = scope.input_receipt();
    let mut facet_only = selected.clone();
    facet_only
        .source_members
        .remove(&SourceReadKey::Content(aggregate));
    facet_only.aggregates.retain(|(id, _)| *id != aggregate);
    let facet_only = receiver.freeze_selected(&facet_only).unwrap();
    assert!(
        facet_only
            .aggregate_pins
            .source
            .get(&SourceReadKey::Content(aggregate))
            .is_none()
    );
    assert!(facet_only.aggregate_pins.get(&aggregate).is_none());
    let receiver = receiver.freeze_selected(&selected).unwrap();
    let seal = |records: crate::SemanticImageRecords<'_>,
                bodies: &[Arc<crate::SemanticDataProjection>]| {
        let demand = BTreeSet::from([aggregate]);
        records
            .with_executable_bodies(bodies)
            .unwrap()
            .selected_execution_stores(
                &BTreeSet::from([ty, scalar]),
                &BTreeSet::new(),
                &demand,
                &demand,
            )
    };
    let completed_body = {
        let selected = receiver.image_records().selected_values([], []).unwrap();
        Arc::new(
            receiver
                .project_emitted_body_data(
                    &owner,
                    &selected,
                    [ty],
                    [],
                    BTreeSet::from([ty]),
                    BTreeSet::new(),
                )
                .unwrap(),
        )
    };
    // Both body orderings use one committed record, including a receiver
    // that still selects the exact checked Shape.
    let earlier_receiver = body.stores().construction.as_ref().unwrap();
    let abandoned_receiver = abandoned_body.stores().construction.as_ref().unwrap();
    // Equal physical records alone are legal; they share no transition proof.
    for pair in [[Arc::clone(&body), Arc::clone(&abandoned_body)], [
        Arc::clone(&abandoned_body),
        Arc::clone(&body),
    ]] {
        let output = seal(earlier_receiver.image_records(), &pair).unwrap();
        assert!(Arc::ptr_eq(
            &output.image_records().aggregate_record(aggregate).unwrap(),
            shape.definition(),
        ));
        let bodies = [
            Arc::clone(&pair[0]),
            Arc::clone(&completed_body),
            Arc::clone(&pair[1]),
        ];
        assert!(matches!(
            seal(receiver.image_records(), &bodies),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    for (receiver, shape_body) in [
        (earlier_receiver, &abandoned_body),
        (abandoned_receiver, &body),
    ] {
        let bodies = [Arc::clone(shape_body), Arc::clone(&completed_body)];
        assert!(matches!(
            seal(receiver.image_records(), &bodies),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    // A selected facet must not stand in for the reader's different claim,
    // even when the image need not store a separate whole-record pin.
    let mut crossed = earlier_receiver.as_ref().clone();
    crossed.aggregate_pins.remove(&aggregate);
    crossed.aggregate_pins.source.insert(
        SourceReadKey::SelectedShape(aggregate),
        SourceRead::SelectedShape(abandoned.clone()),
    );
    assert!(matches!(
        seal(crossed.image_records(), &[Arc::clone(&completed_body)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    for bodies in [[Arc::clone(&body), Arc::clone(&completed_body)], [
        Arc::clone(&completed_body),
        Arc::clone(&body),
    ]] {
        for records in [
            receiver.image_records(),
            facet_only.image_records(),
            earlier_receiver.image_records(),
        ] {
            let output = seal(records, &bodies).unwrap();
            assert!(Arc::ptr_eq(
                &output.image_records().aggregate_record(aggregate).unwrap(),
                content.definition()
            ));
        }
    }
    let mut facet_shape = earlier_receiver.as_ref().clone();
    facet_shape
        .aggregate_pins
        .source
        .remove(&SourceReadKey::SelectedShape(aggregate));
    facet_shape.aggregate_pins.remove(&aggregate);
    let project = |image: &SemanticConstructionImage| {
        let selected = image.image_records().selected_values([], []).unwrap();
        Arc::new(
            image
                .project_emitted_body_data(
                    &owner,
                    &selected,
                    [ty],
                    [],
                    BTreeSet::from([ty]),
                    BTreeSet::new(),
                )
                .unwrap(),
        )
    };
    let facet_body = project(&facet_shape);
    assert!(Arc::ptr_eq(
        &facet_body.records().aggregate_record(aggregate).unwrap(),
        shape.definition()
    ));
    seal(facet_only.image_records(), &[facet_body]).unwrap();

    // Executable sealing can use the original writer's proof from the
    // complete-side frozen source, even if neither complete-side view opened
    // a local Content facet. The two projections are issued independently.
    let mut captured = facet_only.clone();
    captured.member_facets = Arc::new(MemberFacets::default());
    assert!(captured.placed_value_layout_receipt(aggregate).is_none());
    let output = seal(captured.image_records(), &[Arc::clone(&body)]).unwrap();
    assert!(Arc::ptr_eq(
        &output.image_records().aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
    let captured_body = project(&captured);
    for (records, bodies) in [
        (captured.image_records(), [
            Arc::clone(&body),
            Arc::clone(&captured_body),
        ]),
        (captured.image_records(), [
            Arc::clone(&captured_body),
            Arc::clone(&body),
        ]),
        (earlier_receiver.image_records(), [
            Arc::clone(&body),
            Arc::clone(&captured_body),
        ]),
    ] {
        let output = seal(records, &bodies).unwrap();
        assert!(Arc::ptr_eq(
            &output.image_records().aggregate_record(aggregate).unwrap(),
            content.definition()
        ));
    }

    // A cold capture must not learn the writer seal from a later commit,
    // even if the exact eventual whole record reaches it independently.
    let mut cold = captured.clone();
    cold.source = Arc::clone(&earlier_receiver.source);
    assert!(
        cold.source
            .aggregates()
            .issued_source_content(aggregate)
            .is_none()
    );
    cold.aggregate_pins
        .insert(aggregate, Arc::clone(content.definition()));
    let cold_body = project(&cold);
    let mut unproved = captured.clone();
    unproved
        .aggregate_pins
        .insert(aggregate, Arc::new((**content.definition()).clone()));
    for failure in [
        seal(cold.image_records(), &[
            Arc::clone(&body),
            Arc::clone(&captured_body),
        ]),
        seal(captured.image_records(), &[Arc::clone(&body), cold_body]),
        seal(captured.image_records(), &[
            Arc::clone(&abandoned_body),
            Arc::clone(&captured_body),
        ]),
        seal(unproved.image_records(), &[
            Arc::clone(&body),
            Arc::clone(&captured_body),
        ]),
    ] {
        assert!(
            matches!(failure, Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
        );
    }

    // Sharing the same Arc does not promote an independent exact record claim.
    facet_shape
        .aggregate_pins
        .insert(aggregate, Arc::clone(shape.definition()));
    let exact_body = project(&facet_shape);
    for bodies in [
        [
            Arc::clone(&body),
            Arc::clone(&completed_body),
            Arc::clone(&exact_body),
        ],
        [
            Arc::clone(&exact_body),
            Arc::clone(&completed_body),
            Arc::clone(&body),
        ],
    ] {
        assert!(
            matches!(seal(receiver.image_records(), &bodies), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
        );
    }
    let mut independent_shape = facet_only.clone();
    independent_shape
        .aggregate_pins
        .insert(aggregate, Arc::new((**shape.definition()).clone()));
    assert!(
        matches!(seal(independent_shape.image_records(), &[Arc::clone(&completed_body)]), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    let output = seal(receiver.image_records(), &[
        Arc::clone(&body),
        Arc::clone(&body),
    ])
    .unwrap();
    assert!(Arc::ptr_eq(
        &output.image_records().aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
    let output = seal(facet_only.image_records(), &[Arc::clone(&body)]).unwrap();
    assert!(Arc::ptr_eq(
        &output.image_records().aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
    let mut independent = facet_only.clone();
    independent
        .aggregate_pins
        .insert(aggregate, Arc::new((**content.definition()).clone()));
    for failure in [
        seal(independent.image_records(), &[Arc::clone(&body)]),
        seal(entry.image_records(), &[Arc::clone(&body)]),
        seal(receiver.image_records(), &[Arc::clone(&other_body)]),
        seal(facet_only.image_records(), &[Arc::clone(&other_body)]),
        seal(receiver.image_records(), &[body, other_body]),
    ] {
        assert!(
            matches!(failure, Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
        );
    }
}

#[test]
fn forwarded_values_preserve_the_receivers_closed_shape_read() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let forwarded_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &inputs);
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    set_field_type(&mut draft, 1, scalar);
    let (slot, draft) = publish_source_slot(&owner, draft, &namespace, member, &inputs);
    let abandoned = draft.selected_member_shape(ty, &inputs).unwrap();
    drop(draft);
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    let shape = draft.seal_source_member_shape(ty, &inputs).unwrap();
    assert!(Arc::ptr_eq(shape.definition(), abandoned.definition()));
    draft.definition_mut().source_complete = true;
    let replacement = draft.selected_member_shape(ty, &inputs).unwrap();
    assert!(
        shape
            .definition()
            .same_member_shape(replacement.definition())
    );
    let before_content_cut = owner.snapshot().revision();
    let prepared = owner
        .prepare_source_members(draft, &namespace, &inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("source content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("committed source Content");
    };
    let receiving = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let shape_inputs = receiving.admit_selected_member_shape(&shape).unwrap();
    let records = receiving.records();
    assert!(matches!(records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, content.definition())));
    let mut baseline = records.input_receipt();
    // A folded producer can carry the Shape without any Content read, while
    // the receiving scope has selected the exact completed record.
    let content_only = receiving.freeze_selected(&baseline).unwrap();
    let receiver = content_only.fork_for_construction(&owner).unwrap();
    // The original Unit's check can retain just the Content read, with no
    // duplicate physical pin or lexical Shape in its resumed record scope.
    let original = receiver
        .resume_selected_record_scope(&content_only, &baseline)
        .unwrap();
    assert!(
        original
            .aggregates
            .lock()
            .unwrap()
            .get(&aggregate)
            .is_none()
    );
    let projected = receiver
        .prepare_checked_initializer_transfer(&original, &baseline, &shape_inputs)
        .unwrap();
    let physical = projected.receipt();
    assert!(
        physical
            .source_members
            .get(&SourceReadKey::Content(aggregate))
            .is_some_and(|read| {
                read.content_publication()
                    .is_some_and(|actual| actual.same_publication(&content))
            })
    );
    assert!(
        !physical
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    projected
        .freeze_selected(physical)
        .unwrap()
        .authenticates(physical)
        .unwrap();
    drop(projected);
    for wrong in [&abandoned, &replacement] {
        assert!(matches!(
            receiver.prepare_checked_initializer_transfer(&original, &baseline, &wrong.read_receipt()),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    let scope = receiver.selected_record_scope().unwrap();
    let shape_key = SourceReadKey::SelectedShape(aggregate);
    assert!(
        !scope
            .input_receipt()
            .source_members
            .contains_key(&shape_key)
    );
    assert!(matches!(scope.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, content.definition())));
    assert!(Arc::ptr_eq(
        scope.aggregates.lock().unwrap().get(&aggregate).unwrap(),
        content.definition(),
    ));
    assert!(!shape_inputs.contains_source_content(aggregate));
    assert!(content.closes_shape(&shape));
    assert!(!content.closes_shape(&abandoned));
    assert!(!content.closes_shape(&replacement));
    let retained_content = scope.input_receipt();
    let content_key = SourceReadKey::Content(aggregate);
    let mut paired = shape_inputs.clone();
    paired.image_revision = Some(before_content_cut);
    paired.source_members.insert(
        content_key,
        retained_content
            .source_members
            .get(&content_key)
            .unwrap()
            .clone(),
    );
    assert_ne!(paired.image_revision, retained_content.image_revision);
    let admitted = receiver
        .prepare_scoped_receipts(&scope, &retained_content, [&paired])
        .unwrap();
    assert!(!admitted.receipt().source_members.contains_key(&shape_key));
    let mut selected_pair = retained_content.clone();
    selected_pair.merge_selected(admitted.receipt()).unwrap();
    let paired_image = admitted.freeze_selected(&selected_pair).unwrap();
    paired_image.authenticates(&selected_pair).unwrap();
    drop(admitted);
    assert!(Arc::ptr_eq(
        &paired_image
            .image_records()
            .aggregate_record(aggregate)
            .unwrap(),
        content.definition()
    ));

    let mut unrelated = paired.clone();
    unrelated
        .source_members
        .insert(shape_key, SourceRead::SelectedShape(replacement.clone()));
    let mut conflicting = paired.clone();
    conflicting.aggregates.retain(|(id, _)| *id != aggregate);
    let index = conflicting
        .aggregates
        .partition_point(|(id, _)| *id < aggregate);
    conflicting.aggregates.insert(
        index,
        (aggregate, Arc::new((**content.definition()).clone())),
    );
    for incoming in [&shape_inputs, &unrelated, &conflicting] {
        assert!(
            matches!(receiver.prepare_scoped_receipts(&scope, &retained_content, [incoming]),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
        );
    }
    // A placed operand forwards the exact Shape used to produce its bytes.
    // The completed reader keeps its own writer and need not reopen the Shape.
    let placed = receiver
        .prepare_scoped_placed_value(
            &scope,
            &retained_content,
            &shape_inputs,
            std::slice::from_ref(&shape_inputs),
        )
        .unwrap();
    assert!(!placed.receipt().source_members.contains_key(&shape_key));
    let mut selected_placed = retained_content.clone();
    selected_placed.merge_selected(placed.receipt()).unwrap();
    placed
        .freeze_selected(&selected_placed)
        .unwrap()
        .authenticates(&selected_placed)
        .unwrap();
    drop(placed);
    for wrong_layout in [abandoned.read_receipt(), replacement.read_receipt()] {
        assert!(matches!(
            receiver.prepare_scoped_placed_value(
                &scope,
                &retained_content,
                &shape_inputs,
                std::slice::from_ref(&wrong_layout),
            ),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
        assert!(matches!(
            receiver.prepare_scoped_placed_value(
                &scope,
                &retained_content,
                &wrong_layout,
                std::slice::from_ref(&wrong_layout),
            ),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    assert!(retained_content.same_inputs(&scope.input_receipt()));

    let transferred = receiver
        .prepare_initializer_transfer(&scope, [(&shape_inputs, true)])
        .unwrap();
    assert!(
        !transferred
            .receipt()
            .source_members
            .contains_key(&shape_key)
    );
    let selected = transferred.receipt().clone();
    let content_key = SourceReadKey::Content(aggregate);
    assert!(
        selected
            .source_members
            .get(&content_key)
            .unwrap()
            .same_facet(
                scope
                    .input_receipt()
                    .source_members
                    .get(&content_key)
                    .unwrap()
            )
    );
    let result = transferred.freeze_selected(&selected).unwrap();
    result.authenticates(&selected).unwrap();
    drop(transferred);
    assert!(Arc::ptr_eq(
        &result.image_records().aggregate_record(aggregate).unwrap(),
        content.definition(),
    ));
    for inputs in [vec![(&shape_inputs, false)], vec![
        (&shape_inputs, true),
        (&shape_inputs, false),
    ]] {
        assert!(
            matches!(receiver.prepare_initializer_transfer(&scope, inputs),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
        );
    }
    assert!(
        matches!(receiver.prepare_initializer_transfer(&scope, [(&replacement.read_receipt(), true)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );

    baseline.merge_selected(&shape_inputs).unwrap();
    let frozen = receiving.freeze_selected(&baseline).unwrap();
    let (_, forwarded) = frozen
        .extend_selected(&owner, &baseline, [forwarded_type], [])
        .unwrap();
    assert!(!baseline.same_inputs(&forwarded));

    let receiver = frozen.fork_for_construction(&owner).unwrap();
    let scope = receiver.selected_record_scope().unwrap();
    assert!(matches!(receiver.prepare_selected_values(&forwarded),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate));
    // The frozen scope really holds both exact reads. A retained observation
    // does not turn an independent input into initializer provenance.
    let retained = scope.input_receipt();
    let mut missing_writer = retained.clone();
    missing_writer.source_members.remove(&content_key);
    assert!(
        matches!(
            receiver.prepare_scoped_receipts(&scope, &missing_writer, [&shape_inputs]),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ),
        "a caller cannot discharge its Shape using a writer it did not retain"
    );
    for key in [shape_key, content_key] {
        assert!(
            retained
                .source_members
                .get(&key)
                .unwrap()
                .same_facet(forwarded.source_members.get(&key).unwrap())
        );
    }
    // Frozen scopes retain the exact completed Content, not a duplicate whole-record pin.
    let shape_transfer = receiver
        .prepare_initializer_transfer(&scope, [(&shape_inputs, true)])
        .expect("the receiver's completed writer closes this initializer Shape");
    assert!(
        shape_transfer
            .receipt()
            .source_members
            .contains_key(&content_key)
    );
    assert!(
        !shape_transfer
            .receipt()
            .source_members
            .contains_key(&shape_key)
    );
    drop(shape_transfer);
    // The original initializer can also arrive while the receiver still
    // pins the exact predecessor physically, not just as a source facet.
    scope
        .aggregates
        .lock()
        .unwrap()
        .insert(aggregate, Arc::clone(shape.definition()));
    let duplicate = receiver
        .prepare_initializer_transfer(&scope, [(&shape_inputs, true)])
        .expect("the exact marked read uses its committed writer's proof");
    let delta = duplicate.receipt();
    assert!(delta.source_members.get(&content_key).is_some_and(|read| {
        read.same_facet(retained.source_members.get(&content_key).unwrap())
    }));
    assert!(!delta.source_members.contains_key(&shape_key));
    duplicate
        .freeze_selected(delta)
        .unwrap()
        .authenticates(delta)
        .unwrap();
    drop(duplicate);
    assert!(Arc::ptr_eq(
        scope.aggregates.lock().unwrap().get(&aggregate).unwrap(),
        shape.definition(),
    ));
    assert!(matches!(
        receiver.prepare_initializer_transfer(&scope, [(&shape_inputs, false)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    assert!(matches!(
        receiver.prepare_selected_values(&shape_inputs),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    for wrong in [&abandoned, &replacement] {
        let mut incoming = shape_inputs.clone();
        incoming
            .source_members
            .insert(shape_key, SourceRead::SelectedShape(wrong.clone()));
        assert!(matches!(
            receiver.prepare_initializer_transfer(&scope, [(&incoming, true)]),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    let provisional_key = SourceReadKey::ProvisionalContent(aggregate);
    scope.aggregates.lock().unwrap().source.insert(
        provisional_key,
        SourceRead::ProvisionalContent(ProvisionalSourceContent::new(
            SourceMemberNamespaceRead {
                namespace: namespace.clone(),
                source: Arc::clone(scope.source_image().unwrap()),
            },
            Arc::clone(shape.definition()),
        )),
    );
    assert!(matches!(
        receiver.prepare_initializer_transfer(&scope, [(&shape_inputs, true)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    scope
        .aggregates
        .lock()
        .unwrap()
        .source
        .remove(&provisional_key);
    let mut changed_layout = shape.definition().as_ref().clone();
    changed_layout
        .set_template_field_type(member, forwarded_type)
        .unwrap();
    changed_layout.source_complete = true;
    scope
        .aggregates
        .lock()
        .unwrap()
        .insert(aggregate, Arc::new(changed_layout));
    assert!(
        matches!(
            receiver.prepare_initializer_transfer(&scope, [(&forwarded, true)]),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ),
        "even a paired Shape and Content cannot supersede a different whole-record pin"
    );
    let changed = scope.input_receipt();
    assert!(matches!(
        receiver.prepare_checked_initializer_transfer(&scope, &changed, &forwarded),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    assert!(changed.same_inputs(&scope.input_receipt()));
    assert!(matches!(
        receiver.prepare_initializer_transfer(&scope, [(&shape_inputs, true)]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    scope.aggregates.lock().unwrap().remove(&aggregate);
    for inputs in [
        vec![(&shape_inputs, false)],
        vec![(&forwarded, false)],
        vec![(&forwarded, true), (&forwarded, false)],
    ] {
        let outcome = receiver
            .prepare_initializer_transfer(&scope, inputs)
            .map(|_| ());
        assert!(
            matches!(outcome, Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate),
            "independent forwarded Shape must be rejected, got {outcome:?}"
        );
    }
    let transferred = receiver
        .prepare_initializer_transfer(&scope, [(&forwarded, true)])
        .unwrap();
    assert!(
        !transferred
            .receipt()
            .source_members
            .contains_key(&SourceReadKey::SelectedShape(aggregate))
    );
    drop(transferred);
    let mut wrong = forwarded.clone();
    wrong.source_members.insert(
        SourceReadKey::SelectedShape(aggregate),
        SourceRead::SelectedShape(replacement.clone()),
    );
    assert!(
        matches!(receiver.prepare_initializer_transfer(&scope, [(&wrong, true)]), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    let admitted = receiver
        .prepare_scoped_receipts(&scope, &baseline, [&forwarded])
        .unwrap()
        .commit();
    let mut retained = baseline.clone();
    retained.merge_selected(&admitted).unwrap();
    assert!(retained.same_inputs(&forwarded));
    let before = scope.input_receipt();
    assert!(
        matches!(receiver.prepare_scoped_receipts(&scope, &retained, [&replacement.read_receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    assert!(before.same_inputs(&scope.input_receipt()));

    // A whole-record observation may coexist with Content in the reader;
    // receipt capture normalizes its redundant pin into the Content proof.
    scope
        .aggregates
        .lock()
        .unwrap()
        .entry(aggregate)
        .or_insert_with(|| Arc::clone(content.definition()));
    let retained = scope.input_receipt();
    assert!(retained.contains_source_content(aggregate));
    assert!(!retained.aggregates.iter().any(|(id, _)| *id == aggregate));
    let mut direct_read = retained.clone();
    direct_read
        .aggregates
        .push((aggregate, Arc::clone(content.definition())));
    for _ in 0..2 {
        receiver
            .prepare_scoped_receipts(&scope, &retained, [&direct_read])
            .unwrap()
            .commit();
        assert!(retained.same_inputs(&scope.input_receipt()));
    }
    direct_read.aggregates[0].1 = Arc::new((**content.definition()).clone());
    assert!(
        matches!(receiver.prepare_scoped_receipts(&scope, &retained, [&direct_read]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    assert!(retained.same_inputs(&scope.input_receipt()));
    assert!(Arc::ptr_eq(
        scope.aggregates.lock().unwrap().get(&aggregate).unwrap(),
        content.definition()
    ));
}

#[test]
fn composed_members_preserve_the_original_committed_source_receipt() {
    let owner = SemanticStoreOwner::new();
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let pending_type = owner.intern_type(Type::Unknown {
        name: "Pending_Field".into(),
    });
    let layout = AggregateMemberLayout {
        alignment: None,
        placement: crate::AggregateMemberPlacement::Absent,
    };
    // The source fixture needs only storage fields. The general Holder
    // fixture has an associated declaration, whose mixed body cannot accept
    // a changed field list through the fields-only composition builder.
    let (aggregate, ty) = source_layout_aggregate(&owner, "Lexical_Storage", 64153, &[
        ("head", scalar, layout.clone()),
        ("tail", pending_type, layout.clone()),
    ]);
    let records = owner.records();
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    set_field_type(&mut draft, 1, scalar);
    let member = draft
        .definition()
        .field_member_at(1)
        .unwrap()
        .unwrap()
        .identity();
    let (slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("source content publication: {:?}", refusal.reason));
    let source_shape = prepared.selected_member_shape(ty).unwrap();
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("actual committed source content");
    };
    let array = owner.intern_type(Type::FixedArray {
        element: ty,
        length: 2,
    });
    let (wrapper, wrapper_ty, _) = source_record_named(&owner, "Lexical_Wrapper", 64155, [
        ("items", array),
        ("tail", scalar),
    ]);
    let wrapper_namespace = close_namespace(&owner, wrapper, &owner.records().input_receipt());
    let wrapper_source = Arc::new(owner.snapshot());
    let wrapper_origin = owner
        .construction_for_image(Arc::clone(&wrapper_source))
        .unwrap();
    let writer_reader = wrapper_origin.records();
    let mut structural = StructuralSourceMembers::new(writer_reader.input_receipt());
    assert!(matches!(
        structural.read(&writer_reader, aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, content.definition())
    ));
    let wrapper_inputs = writer_reader.input_receipt();
    assert!(wrapper_inputs.contains_source_content(aggregate));
    assert!(!wrapper_inputs.pins_aggregate(content.definition()));
    let mut independent = StructuralSourceMembers::new(wrapper_inputs.clone());
    assert!(matches!(
        independent.read(&writer_reader, aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, content.definition())
    ));
    assert!(independent.selections(&wrapper_inputs).is_empty());
    let mut wrapper_draft = owner.edit_source_members(wrapper, &wrapper_inputs).unwrap();
    wrapper_draft.source_complete = true;
    let wrapper_product = owner
        .prepare_source_publication(
            wrapper_draft,
            SourcePublicationRequest::Members {
                namespace: &wrapper_namespace,
                slots: &[],
                structural: Some(&structural),
            },
            &wrapper_inputs,
        )
        .unwrap_or_else(|refusal| panic!("lexical wrapper publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(wrapper_content) = publish(&owner, wrapper_product) else {
        panic!("one committed lexical wrapper")
    };
    assert!(wrapper_content.0.inputs.structural_content[&aggregate].same_publication(&content));
    assert!(!wrapper_content.0.inputs.aggregates.contains_key(&aggregate));

    // Same exact declaration is both a structural field and the type of a
    // retained value. Exercise which root reaches it first by reversing fields.
    let number = owner.intern_constant(crate::ConstantValue::Integer(0.into()));
    let captured_default = owner.intern_constant(crate::ConstantValue::Aggregate {
        ty,
        fields: vec![(Some("head".into()), number), (Some("tail".into()), number)],
    });
    let mut strong_inputs = Vec::new();
    for (offset, labels) in [["plain", "defaulted"], ["defaulted", "plain"]]
        .into_iter()
        .enumerate()
    {
        let (strong, ..) = source_record_named(
            &owner,
            "Strong_Wrapper",
            64156 + offset as u64,
            labels.map(|label| (label, ty)),
        );
        let mut strong = owner
            .records()
            .aggregate_record(strong)
            .unwrap()
            .as_ref()
            .clone();
        let fields = strong
            .template_fields()
            .unwrap()
            .try_map_records(|field| {
                let mut field_spec = field.payload.clone();
                if field.name == "defaulted" {
                    field_spec.initialization =
                        FieldInitializationSpec::DeclaredDefault(captured_default);
                }
                Ok::<_, std::convert::Infallible>(field_spec)
            })
            .unwrap();
        strong.set_template_fields(fields);
        let exact = project_test_aggregate_records(&owner, &wrapper_inputs).unwrap();
        let state = owner.state.stores.lock().unwrap();
        let captured = crate::aggregates::AggregateFinalizationInputs::capture_source_definition(
            &strong,
            &exact,
            &state.stores.aggregates,
            &state.stores.types,
            &state.stores.constants,
            &structural.selections(&wrapper_inputs),
        )
        .unwrap();
        assert!(Arc::ptr_eq(
            &captured.aggregates[&aggregate],
            content.definition()
        ));
        assert!(!captured.structural_content.contains_key(&aggregate));
        strong_inputs.push((captured, exact));
    }
    let (outer, _) = source_layout_aggregate(&owner, "Composed_Storage", 64154, &[
        ("items", array, layout.clone()),
        ("tail", pending_type, layout),
    ]);
    let outer_namespace = close_namespace(&owner, outer, &owner.records().input_receipt());
    let original = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert!(matches!(
        original.records().source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(_))
    ));
    let selected = original.records().input_receipt();
    assert!(
        matches!(selected.source_members.get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(read)) if read.publication.same_publication(&content))
    );
    let shape_with = |ty| {
        let mut definition = source_shape.definition().as_ref().clone();
        crate::append_test_field(
            &mut definition,
            ("contributed".into(), crate::default_field(ty), Vec::new()),
        );
        let mut candidate = owner.compose_member_shape(&source_shape).unwrap();
        candidate.set_template_fields(
            definition
                .template_fields()
                .unwrap()
                .try_map_records(|member| Ok::<_, std::convert::Infallible>(member.payload.clone()))
                .unwrap(),
        );
        candidate
            .finish([&owner.records().selected_values([ty], []).unwrap()])
            .unwrap()
    };
    let shape = shape_with(scalar);
    let wide_array = owner.intern_type(Type::FixedArray {
        element: scalar,
        length: 5,
    });
    let wide = shape_with(wide_array);
    let read_wrapper = |construction: &SemanticConstruction<'_>| {
        let records = construction.records();
        let pending = records
            .source_content_pending_read(wrapper)
            .unwrap()
            .unwrap();
        let read = construction
            .prepare_source_content(&records, &pending, &wrapper_content)
            .unwrap();
        assert!(read.receipt().contains_source_content(wrapper));
        assert!(Arc::ptr_eq(&read.commit(), wrapper_content.definition()));
    };
    let physical = |shape: &crate::SelectedMemberShape, writer_first| {
        let construction = owner
            .construction_for_image(Arc::clone(&wrapper_source))
            .unwrap();
        if writer_first {
            read_wrapper(&construction);
        }
        construction.admit_selected_member_shape(shape).unwrap();
        if !writer_first {
            read_wrapper(&construction);
        }
        let selected = construction.records().input_receipt();
        assert!(selected.contains_source_content(wrapper));
        assert!(!selected.contains_source_content(aggregate));
        construction
    };
    let narrow_reader = physical(&shape, true);
    let wide_reader = physical(&wide, false);
    for (consumer, expected_size) in [(&wide_reader, 60), (&narrow_reader, 28)] {
        let records = consumer.records();
        let mut layout = crate::LayoutStore::new();
        let selected = layout
            .layout_of_records(&records, wrapper_ty, &TargetSpec::linux_x86_64())
            .unwrap();
        assert_eq!(layout.get(selected).unwrap().size, expected_size);
        assert!(Arc::ptr_eq(
            &records.aggregate_record(wrapper).unwrap(),
            wrapper_content.definition(),
        ));
    }
    // Transport may not erase an independently selected lexical record.
    let independently_pinned = owner
        .construction_for_image(Arc::clone(&wrapper_source))
        .unwrap();
    assert!(matches!(
        independently_pinned.records().closed_source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, content.definition())
    ));
    read_wrapper(&independently_pinned);
    assert!(
        independently_pinned
            .records()
            .input_receipt()
            .contains_source_content(aggregate)
    );
    assert!(matches!(
        independently_pinned.admit_selected_member_shape(&wide),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate,
    ));
    assert!(
        !shape
            .definition()
            .same_member_shape(source_shape.definition())
    );
    let selected_body = |image: &SemanticConstructionImage| {
        let selected = image.image_records().selected_values([], []).unwrap();
        Arc::new(
            image
                .project_emitted_body_data(
                    &owner,
                    &selected,
                    [ty],
                    [],
                    BTreeSet::from([ty]),
                    BTreeSet::new(),
                )
                .unwrap(),
        )
    };
    let lexical_body = selected_body(&original.freeze_selected(&selected).unwrap());
    let staged = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let staged_receipt = staged.admit_selected_member_shape(&shape).unwrap();
    let composed_body = selected_body(&staged.freeze_selected(&staged_receipt).unwrap());
    assert!(Arc::ptr_eq(
        &composed_body.records().aggregate_record(aggregate).unwrap(),
        shape.definition()
    ));
    let staged_records = staged.records();
    assert!(
        matches!(staged_records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, content.definition()))
    );
    let mut paired_receipt = staged_records.input_receipt();
    paired_receipt.merge_selected(&staged_receipt).unwrap();
    let paired = staged.freeze_selected(&paired_receipt).unwrap();
    assert!(paired.aggregate_pins.get(&aggregate).is_none());
    assert!(
        matches!(paired.aggregate_pins.source.get(&SourceReadKey::SelectedShape(aggregate)),
        Some(SourceRead::SelectedShape(selected)) if Arc::ptr_eq(selected.definition(), shape.definition()))
    );
    assert!(
        matches!(paired.aggregate_pins.source.get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(read)) if read.publication.same_publication(&content))
    );
    let paired_body = selected_body(&paired);
    assert!(Arc::ptr_eq(
        &paired_body.records().aggregate_record(aggregate).unwrap(),
        shape.definition()
    ));
    // The same allocation cannot borrow the receiver's authority if the body
    // did not select this Shape, even with the exact lexical Content retained.
    let mut unselected = paired.clone();
    unselected
        .aggregate_pins
        .source
        .remove(&SourceReadKey::SelectedShape(aggregate));
    let unselected_body = selected_body(&unselected);
    assert!(Arc::ptr_eq(
        &unselected_body
            .records()
            .aggregate_record(aggregate)
            .unwrap(),
        shape.definition()
    ));
    // Losing the installed publication invalidates the exact read even if
    // its aggregate, Shape and lexical lineage still match.
    let mut unrelated = paired.clone();
    Arc::make_mut(&mut unrelated.member_facets)
        .0
        .remove(&MemberFacetKey::SourceContent(aggregate));
    let unrelated_body = selected_body(&unrelated);
    assert!(Arc::ptr_eq(
        &unrelated_body
            .records()
            .aggregate_record(aggregate)
            .unwrap(),
        shape.definition()
    ));
    let mut definition = shape.definition().as_ref().clone();
    definition.source_complete = true;
    let definition = Arc::new(definition);
    owner
        .publish_composed_members(
            &shape,
            Arc::clone(&definition),
            || Ok::<_, ()>(()),
            |_, _| {},
        )
        .unwrap();
    assert!(Arc::ptr_eq(
        &owner.records().aggregate_record(aggregate).unwrap(),
        &definition
    ));
    assert!(
        owner
            .state
            .stores
            .lock()
            .unwrap()
            .stores
            .aggregates
            .source_content(wrapper)
            .is_some_and(|published| published.same_publication(&wrapper_content))
    );
    {
        let state = owner.state.stores.lock().unwrap();
        for (captured, exact) in strong_inputs {
            assert!(matches!(
                captured.authenticate_current_source_content(
                    &state.stores.aggregates, &state.stores.types, &state.stores.constants, &exact,
                ),
                Err(crate::AggregateFinalizationInputReason::SelectedAggregateChanged(id)) if id == aggregate,
            ));
        }
    }
    let receiver = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let seal_layout = |body| {
        let ids = BTreeSet::from([aggregate]);
        receiver
            .image_records()
            .with_executable_bodies(&[body])
            .unwrap()
            .selected_execution_stores(&BTreeSet::from([ty, scalar]), &BTreeSet::new(), &ids, &ids)
    };
    for body in [composed_body, paired_body] {
        let executable = seal_layout(body).unwrap();
        assert!(Arc::ptr_eq(
            &executable
                .image_records()
                .aggregate_record(aggregate)
                .unwrap(),
            &definition
        ));
    }
    for body in [unselected_body, unrelated_body] {
        assert!(
            matches!(seal_layout(body), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
        );
    }
    assert!(
        matches!(seal_layout(lexical_body), Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    let project = |shape: &crate::SelectedMemberShape| {
        let records = owner.records();
        records.aggregate_record(aggregate).unwrap();
        let mut selected = records.input_receipt();
        selected.merge_selected(&shape.read_receipt()).unwrap();
        project_test_aggregate_records(&owner, &selected)
    };
    let projected = project(&shape).unwrap();
    assert!(Arc::ptr_eq(
        projected.get(&aggregate).unwrap().definition(),
        &definition,
    ));
    assert!(matches!(
        project(&source_shape),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    let records = owner.records();
    records.aggregate_record(aggregate).unwrap();
    let mut composed_inputs = records.input_receipt();
    composed_inputs
        .merge_selected(&shape.read_receipt())
        .unwrap();
    let mut outer_writer = owner.edit_source_members(outer, &composed_inputs).unwrap();
    set_field_type(&mut outer_writer, 1, scalar);
    let tail = outer_writer
        .definition()
        .field_member_at(1)
        .unwrap()
        .unwrap()
        .identity();
    let (slot, mut outer_writer) = publish_source_slot(
        &owner,
        outer_writer,
        &outer_namespace,
        tail,
        &composed_inputs,
    );
    outer_writer.source_complete = true;
    let prepared = owner
        .prepare_source_members(outer_writer, &outer_namespace, &composed_inputs, &[slot])
        .unwrap_or_else(|refusal| panic!("composed storage publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(outer_content) = publish(&owner, prepared) else {
        panic!("completed composed storage publication");
    };
    let uncommitted_reader = original.record_scope().unwrap();
    let pending = original
        .records()
        .source_content_pending_read(outer)
        .unwrap()
        .unwrap();
    original
        .prepare_source_content(&uncommitted_reader, &pending, &outer_content)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &uncommitted_reader.aggregate_record(aggregate).unwrap(),
        &definition
    ));
    assert!(
        matches!(original.prepare_source_content(&original.records(), &pending, &outer_content),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate)
    );
    let receiving = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    receiving.admit_selected_receipts([&selected]).unwrap();
    assert!(
        matches!(receiving.records().source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(record)) if Arc::ptr_eq(&record, content.definition())),
        "an authenticated source receipt must retain its source record, not the composed one"
    );
}

#[test]
fn source_publications_record_their_commit() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, member) = source_record(&owner);
    let records = owner.records();
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    assert!(namespace.is_committed());

    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    set_field_type(
        &mut draft,
        1,
        owner.intern_type(Type::Primitive(PrimitiveType::S32)),
    );
    let (slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    assert!(slot.is_committed());

    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("source content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("source content product");
    };
    assert!(content.is_committed());
}

#[test]
fn source_member_application_readiness_uses_issued_nominal_identity_through_wrappers() {
    let owner = SemanticStoreOwner::new();
    let context = crate::AggregateConstructionContext::context_free(crate::Substitution::default());
    let issuer = owner.owner_id();
    let mut stores = owner.write();
    let SemanticSourceStores {
        types,
        constants,
        aggregates,
    } = stores.fixture_stores_mut();
    let word = types.intern(Type::Primitive(PrimitiveType::S32));
    let binder = crate::GenericParameterId([0x73; 32]);
    let template = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Box".into(),
        source_fingerprint: 734,
    });
    aggregates
        .set_source(template, AggregateSourceId::new(734, TextRange::new(0, 32)))
        .expect("admit the template source");
    {
        let definition = aggregates.get_mut(template).unwrap();
        complete_empty_member_products(definition);
        definition.source_complete = true;
        definition.parameters.push(crate::GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(binder),
            default: crate::GenericParameterDefault::Absent,
        });
    }
    let arguments = vec![crate::AggregateArgument::Type(word)];
    let unresolved = types.intern(Type::Aggregate {
        definition: template,
        arguments: arguments.clone(),
    });
    let symbolic_argument = types.intern(Type::Parameter {
        name: "T".into(),
        identity: binder,
    });
    let symbolic = types.intern(Type::Aggregate {
        definition: template,
        arguments: vec![crate::AggregateArgument::Type(symbolic_argument)],
    });
    let substitution = aggregates
        .substitution_from_arguments(template, &arguments, types)
        .unwrap();
    let crate::AggregateNominalRequest::Reserved(reservation) = aggregates
        .reserve_instance_with_context(
            issuer,
            template,
            &arguments,
            context.with_own_arguments(substitution),
            types,
            constants,
        )
        .unwrap()
    else {
        panic!("the first application reserves its own nominal");
    };
    let instance = reservation.id();
    let mut builder = reservation.begin_member_completion();
    builder.complete_fields_from_template().unwrap();
    aggregates
        .finalize_instance(builder, types, constants)
        .unwrap();
    let resolved = types.intern(Type::Aggregate {
        definition: instance,
        arguments,
    });
    let mut wrapped = |ty| {
        vec![
            ty,
            types.intern(Type::Pointer {
                pointee: ty,
                typed: true,
            }),
            types.intern(Type::FixedArray {
                element: ty,
                length: 2,
            }),
            types.intern(Type::ArrayView { element: ty }),
            types.intern(Type::ResizableArray { element: ty }),
            types.intern(Type::Procedure {
                parameters: Vec::new(),
                returns: vec![ty],
                return_names: Vec::new(),
                directives: Default::default(),
                must_returns: Vec::new(),
                generic_parameters: Vec::new(),
                calling_convention: crate::CallingConvention::Jai,
                context: false,
                variadic_parameter: None,
                specialization_key: Vec::new(),
            }),
        ]
    };
    let unresolved = wrapped(unresolved);
    let resolved = wrapped(resolved);
    for &ty in &unresolved {
        assert!(!source_member_type_is_ready_in(&stores, ty));
    }
    for &ty in &resolved {
        assert!(source_member_type_is_ready_in(&stores, ty));
    }
    assert!(source_member_type_is_captured(
        &|ty| stores.types.get_shared(ty),
        symbolic
    ));
    assert!(!source_member_type_is_ready_in(&stores, symbolic));
    // Readiness needs only nominal identity, not the instance's content.
    // The owner-issued finalized definition retains its original arguments.
    assert!(matches!(
        stores.aggregates.get(instance).unwrap().instance_state(),
        Some(crate::AggregateInstanceState::Finalized(_))
    ));
    drop(stores);

    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(source).unwrap();
    let records = construction.records();
    for (roots, expected) in [(&unresolved, false), (&resolved, true)] {
        for &ty in roots {
            assert_eq!(
                source_member_type_is_ready(
                    &|ty| records.type_record(ty),
                    &|id| records.aggregate_has_resolved_type_identity(id),
                    ty,
                ),
                expected
            );
        }
    }
    let selected = records.input_receipt();
    assert!(!selected.captures_source_body_content(template));
    assert!(!selected.captures_source_body_content(instance));
    let frozen = construction.freeze_selected(&selected).unwrap();
    let captured = frozen.image_records();
    for (roots, expected) in [(&unresolved, false), (&resolved, true)] {
        for &ty in roots {
            assert_eq!(
                source_member_type_is_ready(
                    &|ty| captured.type_record(ty),
                    &|id| captured.aggregate_has_resolved_type_identity(id),
                    ty,
                ),
                expected
            );
        }
    }
}
#[test]
fn rechecking_completed_members_keeps_the_original_namespace_and_content() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ready, member) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let Some(SourceContentRead::NamespacePending(pending)) =
        records.source_content_read(aggregate).unwrap()
    else {
        panic!("source namespace must await publication");
    };
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    set_field_type(&mut draft, 1, ready);
    let (slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    draft.source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("complete members: {:?}", refusal.reason));
    let SourceMemberPublication::Members(original) = publish(&owner, prepared) else {
        panic!("completed source members");
    };
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("the original namespace must await its content admission");
    };
    let current = owner.records();
    let root = current.aggregate_record(aggregate).unwrap();
    let selected = current.input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let prepared = owner
        .prepare_source_namespace(draft, &selected)
        .unwrap_or_else(|refusal| panic!("recheck namespace: {:?}", refusal.reason));
    let (SourceMemberPublication::Namespace(rechecked_namespace), draft) =
        publish_construction(&owner, prepared)
    else {
        panic!("rechecked source namespace");
    };
    assert!(rechecked_namespace.same_publication(&namespace));
    let prepared = owner
        .prepare_source_member_slot(draft, &rechecked_namespace, member, &selected)
        .unwrap_or_else(|refusal| panic!("recheck slot: {:?}", refusal.reason));
    let (SourceMemberPublication::Slot(rechecked_slot), draft) =
        publish_construction(&owner, prepared)
    else {
        panic!("rechecked source slot");
    };
    assert!(rechecked_slot.namespace.same_publication(&namespace));
    assert_eq!(rechecked_slot.ty, ready);
    let prepared = owner
        .prepare_source_members(draft, &rechecked_namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("recheck members: {:?}", refusal.reason));
    let SourceMemberPublication::Members(rechecked) = publish(&owner, prepared) else {
        panic!("rechecked source content");
    };
    assert!(rechecked.same_publication(&original));
    assert!(Arc::ptr_eq(
        &owner.records().aggregate_record(aggregate).unwrap(),
        &root,
    ));
    construction
        .prepare_source_content(&records, &pending, &original)
        .unwrap()
        .commit();
    assert!(Arc::ptr_eq(
        &records.aggregate_record(aggregate).unwrap(),
        &root,
    ));
}

#[test]
fn symbolic_fixed_array_extent_is_not_a_ready_source_member_type() {
    let mut types = crate::TypeInterner::new();
    let element = types.intern(Type::Primitive(PrimitiveType::U8));
    let symbolic = types.intern(Type::FixedArraySymbolic {
        element,
        length: "BUFFER_SIZE".into(),
        generic: None,
        extent: constant_expression(
            b"BUFFER_SIZE",
            crate::ConstantExpressionKind::Name("BUFFER_SIZE".into()),
        ),
    });
    let binder = crate::GenericParameterId([7; 32]);
    let generic = types.intern(Type::FixedArraySymbolic {
        element,
        length: "N".into(),
        generic: Some(binder),
        extent: constant_expression(b"$N", crate::ConstantExpressionKind::Binder(binder)),
    });
    let fixed = types.intern(Type::FixedArray {
        element,
        length: 64,
    });
    let pointer = types.intern(Type::Pointer {
        pointee: symbolic,
        typed: true,
    });
    let generic_pointer = types.intern(Type::Pointer {
        pointee: generic,
        typed: true,
    });
    let error = types.intern(Type::Error);

    for (ty, awaits_extent) in [
        (symbolic, true),
        (pointer, true),
        (generic, false),
        (generic_pointer, false),
        (fixed, false),
        (error, false),
    ] {
        assert_eq!(
            source_member_type_has_pending_extent(&|id| types.get_shared(id), ty),
            awaits_extent,
            "{}",
            ty.0
        );
    }

    assert!(!source_member_type_is_ready(
        &|id| types.get_shared(id),
        &|_| unreachable!("this fixture has no aggregate types"),
        symbolic,
    ));
    assert!(!source_member_type_is_captured(
        &|id| types.get_shared(id),
        symbolic,
    ));
    assert!(source_member_type_is_ready(
        &|id| types.get_shared(id),
        &|_| unreachable!("this fixture has no aggregate types"),
        generic,
    ));
    assert!(source_member_type_is_ready(
        &|id| types.get_shared(id),
        &|_| unreachable!("this fixture has no aggregate types"),
        fixed,
    ));
}

#[test]
fn captured_template_types_distinguish_symbolic_members_from_unknown_names() {
    let mut types = crate::TypeInterner::new();
    let binder = crate::GenericParameterId([9; 32]);
    let dependent = types.intern(Type::DependentMember(
        crate::DependentTypeMember::new(binder, "T", vec!["Item".into()])
            .expect("nonempty dependent member"),
    ));
    let generic = types.intern(Type::Parameter {
        name: "T".into(),
        identity: binder,
    });
    let identityless_dollar = types.intern(Type::Unknown { name: "$T".into() });
    let identityless_hash = types.intern(Type::Unknown { name: "#T".into() });
    let unresolved = types.intern(Type::Unknown {
        name: "Missing".into(),
    });

    assert!(!source_member_type_is_ready(
        &|id| types.get_shared(id),
        &|_| unreachable!("this fixture has no aggregate types"),
        dependent,
    ));
    assert!(source_member_type_is_captured(
        &|id| types.get_shared(id),
        dependent,
    ));
    assert!(source_member_type_is_captured(
        &|id| types.get_shared(id),
        generic,
    ));
    assert!(!source_member_type_is_captured(
        &|id| types.get_shared(id),
        unresolved,
    ));
    assert!(!source_member_type_is_captured(
        &|id| types.get_shared(id),
        identityless_dollar,
    ));
    assert!(!source_member_type_is_captured(
        &|id| types.get_shared(id),
        identityless_hash,
    ));
}

#[test]
fn selected_late_source_type_admits_identity_without_completing_its_members() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let (aggregate, ty, _) = source_record(&owner);
    let provider = owner.snapshot();
    let selected = provider.records().selected_values([ty], []).unwrap();

    assert!(
        construction
            .records()
            .source_content_read(aggregate)
            .unwrap()
            .is_none()
    );
    drop(construction.prepare_selected_values(&selected).unwrap());
    assert!(construction.records().type_record(ty).is_none());
    assert!(
        construction
            .records()
            .aggregate_identity(aggregate)
            .is_none()
    );

    construction.admit_selected_values(&selected).unwrap();
    let records = construction.records();
    assert!(
        matches!(records.type_record(ty).as_deref(), Some(Type::Aggregate { definition, .. }) if *definition == aggregate)
    );
    assert_eq!(
        records.aggregate_identity(aggregate),
        owner.records().aggregate_identity(aggregate)
    );
    assert!(matches!(
        records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::NamespacePending(_))
    ));
    assert!(source.records().type_record(ty).is_none());
    assert!(source.records().aggregate_identity(aggregate).is_none());
}

#[test]
fn selected_late_source_content_freezes_with_its_admitted_namespace() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let (aggregate, ty, source_member) = source_record(&owner);
    let selected = owner.records().selected_values([ty], []).unwrap();
    construction.admit_selected_values(&selected).unwrap();
    let records = construction.record_scope().unwrap();
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("late source namespace")
    };
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("late source content")
    };

    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    set_field_type(
        &mut draft,
        1,
        owner.intern_type(Type::Primitive(PrimitiveType::S32)),
    );
    let (slot, mut draft) = publish_source_slot(
        &owner,
        draft,
        &namespace,
        source_member,
        &records.input_receipt(),
    );
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("late content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(uncommitted) = prepared.publication() else {
        panic!("prepared source content");
    };
    assert!(!uncommitted.proves_aggregate_transition(namespace.definition()));
    let mut premature = records.input_receipt();
    premature.source_members.insert(
        SourceReadKey::Content(aggregate),
        SourceRead::Content(SourceContentReadReceipt {
            publication: uncommitted.clone(),
        }),
    );
    {
        let state = owner.state.stores.lock().unwrap();
        assert!(matches!(
            authenticate_selected_records(&state, owner.owner_id(), &premature),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("late completed source content");
    };
    assert!(content.proves_aggregate_transition(namespace.definition()));
    let equal_but_distinct = Arc::new((**namespace.definition()).clone());
    assert!(!content.proves_aggregate_transition(&equal_but_distinct));
    let other_owner = SemanticStoreOwner::new();
    let (unrelated, ..) = source_record(&other_owner);
    let unrelated = other_owner.records().aggregate_record(unrelated).unwrap();
    assert!(!content.proves_aggregate_transition(&unrelated));
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    let frozen = construction
        .freeze_selected(&selected)
        .expect("freeze admitted late content");
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(aggregate).unwrap(),
        content.definition(),
    ));
    // A receipt may still carry the exact whole record alongside committed
    // Content. Projection keeps that Content as a physical root, even with
    // no type roots supplied by the caller.
    let mut with_pin = selected.clone();
    with_pin
        .aggregates
        .push((aggregate, Arc::clone(content.definition())));
    let pinned = construction.freeze_selected(&with_pin).unwrap();
    let projected = pinned
        .project_execution_data(&owner, &with_pin, [], [], &[])
        .unwrap();
    assert!(projected.concrete_aggregate_ids().any(|id| id == aggregate));
    assert!(Arc::ptr_eq(
        &projected.records().aggregate_record(aggregate).unwrap(),
        content.definition(),
    ));

    // Allocation equality is required even for identical record contents.
    with_pin.aggregates[0].1 = Arc::new((**content.definition()).clone());
    let unproven = construction.freeze_selected(&with_pin).unwrap();
    assert!(matches!(
        unproven.project_execution_data(&owner, &with_pin, [], [], &[]),
        Err(ExecutionProjectionError::Input(SemanticInputError::ChangedAggregate(id))) if id == aggregate
    ));
    assert!(source.records().aggregate_record(aggregate).is_none());
    let foreign_image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert!(matches!(
        foreign_image.freeze_selected(&selected),
        Err(SemanticInputError::DifferentImage)
    ));
}

#[test]
fn rebasing_unfinished_abi_source_clears_schema_role() {
    let owner = SemanticStoreOwner::new();
    for name in ["Code_Node", "Code_Ident"] {
        let id = owner.aggregates_mut().declare(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 0,
        });
        let range = jai_base::TextRange::new(0, 80);
        let mut aggregates = owner.aggregates_mut();
        aggregates
            .set_source(
                id,
                crate::AggregateSourceId::compiler_abi(
                    31002,
                    range,
                    crate::AggregateKind::Struct,
                    name,
                ),
            )
            .unwrap();
        let tagged = Arc::clone(aggregates.get(id).unwrap());
        assert!(tagged.code_node_base || tagged.code_node_kind.is_some());
        aggregates
            .set_source(id, crate::AggregateSourceId::new(31003, range))
            .unwrap();
        let rebased = aggregates.get(id).unwrap();
        assert!(!rebased.code_node_base && rebased.code_node_kind.is_none());
        assert!(tagged.code_node_base || tagged.code_node_kind.is_some());
    }
}

#[test]
fn code_node_schema_role_is_frozen_with_abi_provenance() {
    for compiler_abi in [false, true] {
        let owner = SemanticStoreOwner::new();
        let (aggregate, ty, _) = source_record_named(&owner, "Code_Node", 31001, [
            (
                "field",
                owner.intern_type(Type::Primitive(PrimitiveType::S64)),
            ),
            (
                "second",
                owner.intern_type(Type::Primitive(PrimitiveType::S64)),
            ),
        ]);
        if compiler_abi {
            owner
                .aggregates_mut()
                .set_source(
                    aggregate,
                    crate::AggregateSourceId::compiler_abi(
                        31001,
                        jai_base::TextRange::new(0, 80),
                        crate::AggregateKind::Struct,
                        "Code_Node",
                    ),
                )
                .unwrap();
        }
        let frozen = Arc::new(owner.snapshot());
        let construction = owner.construction_for_image(frozen).unwrap();
        let records = construction.record_scope().unwrap();
        assert_eq!(
            records.aggregate_record(aggregate).unwrap().code_node_base,
            compiler_abi
        );
        let inputs = owner.records().selected_values([ty], []).unwrap();
        let namespace = close_namespace(&owner, aggregate, &inputs);
        assert_eq!(namespace.definition().code_node_base, compiler_abi);
        let Some(SourceNamespaceRead::Pending(pending)) =
            records.source_namespace_read(aggregate).unwrap()
        else {
            panic!("frozen reader must demand the namespace")
        };
        construction
            .prepare_source_namespace(&records, &pending, &namespace)
            .unwrap()
            .commit();
        let Some(SourceContentRead::Pending(pending)) =
            records.closed_source_content_read(aggregate).unwrap()
        else {
            panic!("frozen reader must demand Content")
        };
        let selected = records.input_receipt();
        let draft = owner.edit_source_members(aggregate, &selected).unwrap();
        let fields = draft.definition().template_fields().unwrap().members();
        let first = fields[0].identity;
        let member = fields[1].identity;
        let (first, draft) = publish_source_slot(&owner, draft, &namespace, first, &selected);
        let (second, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &selected);
        draft.definition_mut().source_complete = true;
        let prepared = owner
            .prepare_source_members(draft, &namespace, &selected, &[first, second])
            .unwrap_or_else(|refusal| panic!("Content publication: {:?}", refusal.reason));
        let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
            panic!("published Content")
        };
        construction
            .prepare_source_content(&records, &pending, &content)
            .unwrap()
            .commit();
        assert!(
            matches!(records.closed_source_content_read(aggregate).unwrap(), Some(SourceContentRead::Ready(record)) if record.code_node_base == compiler_abi)
        );
    }
}

#[test]
fn primitive_any_execution_projection_uses_its_issued_content_grant() {
    let owner = SemanticStoreOwner::new();
    let any = owner.intern_type(Type::Primitive(PrimitiveType::Any));
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let pointer = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let type_info = owner.aggregates_mut().declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Type_Info".into(),
        source_fingerprint: 0,
    });
    {
        let mut aggregates = owner.aggregates_mut();
        let definition = aggregates.get_mut(type_info).unwrap();
        crate::complete_empty_member_products(definition);
        definition.source_complete = true;
    }
    let type_info = owner.intern_type(Type::Aggregate {
        definition: type_info,
        arguments: Vec::new(),
    });
    let type_info_pointer = owner.intern_type(Type::Pointer {
        pointee: type_info,
        typed: true,
    });
    let (aggregate, representation, member) = source_record_named(&owner, "Any_Struct", 0, [
        ("type", type_info_pointer),
        ("value_pointer", pointer),
    ]);
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(source).unwrap();
    let records = construction.record_scope().unwrap();
    let selected = records.selected_values([representation], []).unwrap();
    let namespace = close_namespace(&owner, aggregate, &selected);
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("representation namespace must be unpublished");
    };
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("representation content must be unpublished");
    };
    let before = records.input_receipt();
    let before_image = construction.freeze_selected(&before).unwrap();
    assert!(matches!(
        before_image.issue_execution_representation(
            ExecutionRecordKind::Primitive(PrimitiveType::Any),
            representation,
            &before,
        ),
        Err(ExecutionProjectionError::PendingRepresentation(
            PrimitiveType::Any
        ))
    ));
    let draft = owner.edit_source_members(aggregate, &before).unwrap();
    let first = draft.definition().template_fields().unwrap().members()[0].identity;
    let (first, draft) = publish_source_slot(&owner, draft, &namespace, first, &before);
    let (second, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &before);
    let shape = draft
        .seal_source_member_shape(representation, &before)
        .unwrap();
    let shape_only = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let shape_read = shape_only.admit_selected_member_shape(&shape).unwrap();
    let shape_image = shape_only.freeze_selected(&shape_read).unwrap();
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &before, &[first, second])
        .unwrap_or_else(|refusal| panic!("representation publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("published representation content");
    };
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    let image = construction.freeze_selected(&selected).unwrap();
    let grant = image
        .issue_execution_representation(
            ExecutionRecordKind::Primitive(PrimitiveType::Any),
            representation,
            &selected,
        )
        .unwrap();
    let projected = shape_image
        .project_execution_data(&owner, &shape_read, [any], [], std::slice::from_ref(&grant))
        .unwrap();
    assert!(projected.receipt().contains_source_content(aggregate));
    let empty = image.image_records().selected_values([], []).unwrap();
    let projection = image
        .project_execution_data(&owner, &empty, [any], [], &[grant])
        .unwrap();
    assert_eq!(
        projection.records().type_record(representation).as_deref(),
        Some(&Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new()
        })
    );
    assert_eq!(
        projection
            .records()
            .aggregate_record(aggregate)
            .unwrap()
            .field_records()
            .unwrap()
            .iter()
            .map(|field| field.name().to_string())
            .collect::<Vec<_>>(),
        ["type", "value_pointer"]
    );
    let records = projection.records();
    let descriptor = crate::descriptor_record_view_image(&records, any)
        .unwrap()
        .expect("issued Any representation is usable by descriptor readers");
    assert_eq!(descriptor.representation(), Some(aggregate));
    let fields = descriptor
        .fields_image(
            &records,
            &mut crate::LayoutStore::new(),
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(
        fields
            .iter()
            .map(|field| (field.name.as_str(), field.offset))
            .collect::<Vec<_>>(),
        [("type", 0), ("value_pointer", 8)]
    );
    let selected_stores = records
        .selected_stores(
            projection.receipt().type_ids(),
            projection.receipt().constant_ids(),
            projection.receipt().aggregates.iter().map(|(id, _)| *id),
        )
        .unwrap();
    let rebuilt = selected_stores.builder().finish();
    assert_eq!(
        crate::any_representation_type_image(&rebuilt.image_records()).unwrap(),
        representation
    );
    assert_eq!(
        owner
            .aggregates()
            .find_canonical(AggregateKind::Struct, "Any_Struct"),
        None
    );
    assert!(matches!(
        image.project_execution_data(&owner, &empty, [any], [], &[]),
        Err(ExecutionProjectionError::PendingRepresentation(
            PrimitiveType::Any
        ))
    ));
}

#[test]
fn source_content_requires_the_exact_chain_of_two_field_slot_publications() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, type_id, first, second) = source_pair(&owner);
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let records = construction.record_scope().unwrap();
    let selected = records.input_receipt();
    let namespace = close_namespace(&owner, aggregate, &selected);
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("source namespace remains pending in the original image");
    };
    construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending_content)) =
        records.source_content_read(aggregate).unwrap()
    else {
        panic!("source content remains pending in the original image");
    };

    let first_type = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let second_type = owner.intern_type(Type::Primitive(PrimitiveType::F64));
    assert_ne!(first_type, second_type);
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    draft
        .definition_mut()
        .set_template_field_type(first, first_type)
        .unwrap();
    let (first_slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, first, &records.input_receipt());
    assert_eq!(first_slot.ty(), first_type);
    draft
        .definition_mut()
        .set_template_field_type(second, second_type)
        .unwrap();
    let (second_slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, second, &records.input_receipt());
    assert_eq!(second_slot.ty(), second_type);
    draft.definition_mut().source_complete = true;
    let endpoint = owner.records().aggregate_record(aggregate).unwrap();
    assert!(matches!(
        endpoint.field_member_at(0).unwrap().unwrap().ty(),
        Some(ty) if ty == first_type
    ));
    assert!(matches!(
        endpoint.field_member_at(1).unwrap().unwrap().ty(),
        Some(ty) if ty == second_type
    ));

    let original_draft = std::ptr::from_ref(&*draft);
    let refusal = match owner.prepare_source_members(
        draft,
        &namespace,
        &records.input_receipt(),
        std::slice::from_ref(&first_slot),
    ) {
        Err(refusal) => refusal,
        Ok(_) => panic!("the second field needs its own committed slot proof"),
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::NamespaceChanged(aggregate)
    );
    assert!(std::ptr::eq(original_draft, &*refusal.input));
    assert!(Arc::ptr_eq(
        &endpoint,
        &owner.records().aggregate_record(aggregate).unwrap()
    ));
    assert!(
        !records.input_receipt().contains_source_content(aggregate),
        "a refused content product must not alter the reader receipt"
    );

    let prepared = owner
        .prepare_source_members(refusal.input, &namespace, &records.input_receipt(), &[
            first_slot,
            second_slot,
        ])
        .unwrap_or_else(|refusal| panic!("complete two-slot chain: {:?}", refusal.reason));
    let SourceMemberPublication::Members(uncommitted) = prepared.publication().clone() else {
        panic!("prepared content publication");
    };
    assert!(matches!(
        construction.prepare_source_content(&records, &pending_content, &uncommitted),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    assert!(
        !records.input_receipt().contains_source_content(aggregate),
        "an uncommitted endpoint must not enter the input receipt"
    );
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("completed source content product");
    };
    construction
        .prepare_source_content(&records, &pending_content, &content)
        .unwrap()
        .commit();
    let frozen = construction
        .freeze_selected(&records.input_receipt())
        .expect("both field completions and content freeze together");
    let completed = frozen
        .image_records()
        .aggregate_record(aggregate)
        .expect("frozen completed pair");
    assert_eq!(
        completed.field_member_at(0).unwrap().unwrap().ty(),
        Some(first_type)
    );
    assert_eq!(
        completed.field_member_at(1).unwrap().unwrap().ty(),
        Some(second_type)
    );
    assert!(Arc::ptr_eq(
        &frozen.image_records().type_record(type_id).unwrap(),
        &owner.records().type_record(type_id).unwrap()
    ));
}

#[test]
fn completed_field_slot_does_not_authorize_unrelated_content_changes() {
    #[derive(Clone, Copy)]
    enum Change {
        AssociatedValue,
        InterfaceType,
        Parameters,
        UnderlyingType,
        FieldAlignment,
    }

    for change in [
        Change::AssociatedValue,
        Change::InterfaceType,
        Change::Parameters,
        Change::UnderlyingType,
        Change::FieldAlignment,
    ] {
        let owner = SemanticStoreOwner::new();
        let (aggregate, _, member) = source_record(&owner);
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let records = construction.record_scope().unwrap();
        let selected = records.input_receipt();
        let namespace = close_namespace(&owner, aggregate, &selected);
        let resolved = owner.intern_type(Type::Primitive(PrimitiveType::S64));
        let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
        draft
            .definition_mut()
            .set_template_field_type(member, resolved)
            .unwrap();
        let (slot, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &selected);
        draft.definition_mut().source_complete = true;

        match change {
            Change::AssociatedValue => {
                let replacement = owner.intern_constant(crate::ConstantValue::Integer(29.into()));
                let mut members = MemberProductBuilder::new();
                for mut record in draft
                    .definition()
                    .associated_declarations()
                    .unwrap()
                    .iter()
                    .cloned()
                {
                    if record.name == "TAG" {
                        record.payload.value =
                            crate::AggregateDeclarationValue::Constant(replacement);
                    }
                    members.push(record).unwrap();
                }
                draft
                    .definition_mut()
                    .set_associated_declarations(members.finish());
            },
            Change::InterfaceType => {
                let replacement = owner.intern_type(Type::Primitive(PrimitiveType::U16));
                let crate::InterfaceMemberPublication::Complete(old) =
                    &draft.definition().interface_requirements
                else {
                    panic!("source fixture has a completed interface record");
                };
                let mut members = MemberProductBuilder::new();
                for mut record in old.iter().cloned() {
                    record.payload.ty = replacement;
                    members.push(record).unwrap();
                }
                draft.definition_mut().interface_requirements =
                    crate::InterfaceMemberPublication::Complete(members.finish());
            },
            Change::Parameters => {
                draft
                    .definition_mut()
                    .parameters
                    .push(crate::GenericParameter {
                        name: "Extra".into(),
                        origin: crate::GenericParameterOrigin::Named,
                        ty: Some(owner.intern_type(Type::Primitive(PrimitiveType::U8))),
                        restriction: None,
                        compile_time: true,
                        identity: Some(crate::GenericParameterId([41; 32])),
                        default: crate::GenericParameterDefault::Absent,
                    });
            },
            Change::UnderlyingType => {
                draft.definition_mut().underlying =
                    Some(owner.intern_type(Type::Primitive(PrimitiveType::U16)));
            },
            Change::FieldAlignment => {
                let fields = draft
                    .definition()
                    .template_fields()
                    .unwrap()
                    .members()
                    .iter()
                    .cloned()
                    .map(|mut record| {
                        if record.identity == member {
                            record.payload.layout.alignment = Some(8);
                        }
                        record
                    })
                    .collect::<Vec<_>>();
                let mut product = MemberProductBuilder::new();
                for record in fields {
                    product.push(record).unwrap();
                }
                draft.definition_mut().set_template_fields(product.finish());
            },
        }

        let original_draft = std::ptr::from_ref(&*draft);
        let refusal = match owner.prepare_source_members(draft, &namespace, &selected, &[slot]) {
            Err(refusal) => refusal,
            Ok(_) => panic!("a field slot cannot authorize unrelated completed content"),
        };
        match (change, refusal.reason) {
            (Change::Parameters, SourceMemberPublicationError::NotSourceAggregate) => {},
            (_, SourceMemberPublicationError::NamespaceChanged(id)) if id == aggregate => {},
            (_, reason) => panic!("unexpected source content refusal: {reason:?}"),
        }
        assert!(std::ptr::eq(original_draft, &*refusal.input));
        assert!(
            !owner
                .records()
                .aggregate_record(aggregate)
                .unwrap()
                .source_complete
        );
    }
}

#[test]
fn selected_late_source_content_supersedes_its_image_read_in_both_merge_orders() {
    assert_content_supersedes_image_read(false);
}

#[test]
fn selected_late_source_content_retains_the_pre_namespace_image_read() {
    assert_content_supersedes_image_read(true);
}

fn assert_content_supersedes_image_read(resolve_field_in_namespace: bool) {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ty, member) = source_record(&owner);
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let selected = owner.records().selected_values([ty], []).unwrap();
    construction.admit_selected_values(&selected).unwrap();
    let records = construction.record_scope().unwrap();
    let selected_shell = records
        .aggregate_record(aggregate)
        .expect("selected source aggregate");
    let image_receipt = records.input_receipt();
    assert!(matches!(
        image_receipt
            .source_members
            .get(&SourceReadKey::ImageAggregate(aggregate)),
        Some(SourceRead::ImageAggregate(image))
            if Arc::ptr_eq(&image.source, &source)
                && Arc::ptr_eq(&image.definition, &selected_shell)
    ));
    assert!(
        !image_receipt
            .aggregates
            .iter()
            .any(|(id, _)| *id == aggregate),
        "the image availability is carried by its source read"
    );

    let namespace = if resolve_field_in_namespace {
        let selected = records.input_receipt();
        let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
        set_field_type(
            &mut draft,
            1,
            owner.intern_type(Type::Primitive(PrimitiveType::S32)),
        );
        let prepared = owner
            .prepare_source_namespace(draft, &selected)
            .unwrap_or_else(|refusal| panic!("source namespace preparation: {:?}", refusal.reason));
        let SourceMemberPublication::Namespace(namespace) = publish(&owner, prepared) else {
            panic!("source namespace product");
        };
        assert!(!Arc::ptr_eq(namespace.definition(), &selected_shell));
        namespace
    } else {
        close_namespace(&owner, aggregate, &records.input_receipt())
    };
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("late source namespace");
    };
    construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending_content)) =
        records.source_content_read(aggregate).unwrap()
    else {
        panic!("late source content");
    };

    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    set_field_type(
        &mut draft,
        1,
        owner.intern_type(Type::Primitive(PrimitiveType::S32)),
    );
    let (slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, member, &records.input_receipt());
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("late content publication: {:?}", refusal.reason));
    let SourceMemberPublication::Members(candidate) = prepared.publication() else {
        panic!("late content candidate");
    };
    let mut raw_receipt = image_receipt.clone();
    raw_receipt.source_members.insert(
        SourceReadKey::Content(aggregate),
        SourceRead::Content(SourceContentReadReceipt {
            publication: candidate.clone(),
        }),
    );
    let empty_source = raw_receipt.selected_values_only();
    let image_key = SourceReadKey::ImageAggregate(aggregate);
    assert!(!candidate.is_committed());
    let content_only = BTreeMap::from([(
        SourceReadKey::Content(aggregate),
        raw_receipt.source_members[&SourceReadKey::Content(aggregate)].clone(),
    )]);
    for (current, incoming) in [
        (&*image_receipt.source_members, &content_only),
        (&content_only, &*image_receipt.source_members),
    ] {
        assert!(matches!(
            prepare_source_reads(current, incoming),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }
    let mut before_commit = raw_receipt.clone();
    before_commit.merge_selected(&empty_source).unwrap();
    assert!(before_commit.source_members.contains_key(&image_key));

    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("late completed source content");
    };
    assert!(content.is_committed());
    raw_receipt.merge_selected(&empty_source).unwrap();
    assert!(!raw_receipt.source_members.contains_key(&image_key));
    assert!(
        raw_receipt
            .source_members
            .contains_key(&SourceReadKey::Content(aggregate))
    );
    let consumed = before_commit.merge(empty_source).unwrap();
    assert!(consumed.same_inputs(&raw_receipt));
    assert!(content.proves_aggregate_transition(&selected_shell));
    assert!(
        !content.proves_aggregate_transition(&Arc::new(selected_shell.as_ref().clone())),
        "equal contents in an unissued allocation do not prove a transition"
    );
    construction
        .prepare_source_content(&records, &pending_content, &content)
        .unwrap()
        .commit();

    let selected = records.input_receipt();
    let mut merged = selected.clone();
    let retained_reads = Arc::clone(&merged.source_members.0);
    let constant = owner.intern_constant(ConstantValue::Integer(987_654_321.into()));
    assert!(!selected.constant_ids().any(|id| id == constant));
    let mut value_only = selected.selected_values_only();
    value_only.constants = vec![(constant, owner.records().constant_record(constant).unwrap())];
    merged.merge_selected(&value_only).unwrap();
    assert!(Arc::ptr_eq(&retained_reads, &merged.source_members.0));
    assert!(merged.constant_ids().any(|id| id == constant));

    let SemanticConstructionBacking::Image {
        source,
        member_facets,
        ..
    } = &construction.backing
    else {
        panic!("image construction");
    };
    let mut refreshed = selected.source_members.clone();
    refreshed
        .refresh_for_image(source, &member_facets.lock().unwrap())
        .unwrap();
    assert!(Arc::ptr_eq(&selected.source_members.0, &refreshed.0));

    let captured = construction.freeze_selected(&selected).unwrap();
    assert!(Arc::ptr_eq(
        &captured.aggregate_pins.source.0,
        &selected.source_members.0
    ));
    let mut detached = selected.source_members.clone();
    assert!(Arc::ptr_eq(&selected.source_members.0, &detached.0));
    assert!(
        detached
            .remove(&SourceReadKey::Content(aggregate))
            .is_some()
    );
    assert!(
        selected
            .source_members
            .contains_key(&SourceReadKey::Content(aggregate))
    );
    assert!(
        captured
            .aggregate_pins
            .source
            .contains_key(&SourceReadKey::Content(aggregate))
    );
    assert!(!Arc::ptr_eq(&selected.source_members.0, &detached.0));
    assert!(
        !selected
            .source_members
            .contains_key(&SourceReadKey::ImageAggregate(aggregate))
    );
    assert!(matches!(
        selected.source_members.get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(read))
            if Arc::ptr_eq(read.definition(), content.definition())
    ));
    assert!(
        !selected.aggregates.iter().any(|(id, _)| *id == aggregate),
        "the Content read subsumes its full aggregate pin in the receipt"
    );
    {
        let pins = records.aggregates.lock().unwrap();
        assert!(
            pins.get(&aggregate)
                .is_some_and(|definition| Arc::ptr_eq(definition, content.definition()))
        );
    }

    let forward = prepare_source_reads(&image_receipt.source_members, &selected.source_members)
        .expect("content supersedes its matching image read");
    assert!(
        forward
            .removals
            .contains(&SourceReadKey::ImageAggregate(aggregate))
    );
    assert!(
        forward
            .additions
            .contains_key(&SourceReadKey::Content(aggregate))
    );
    let reverse = prepare_source_reads(&selected.source_members, &image_receipt.source_members)
        .expect("the completed content supersedes the original image read");
    assert!(reverse.removals.is_empty());
    assert!(reverse.additions.is_empty());

    let alternate = owner
        .construction_for_image(Arc::new(source.as_ref().clone()))
        .unwrap();
    let alternate_records = alternate.record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &alternate_records.aggregate_record(aggregate).unwrap(),
        &selected_shell,
    ));
    let alternate_receipt = alternate_records.input_receipt();
    assert!(matches!(
        prepare_source_reads(&image_receipt.source_members, &alternate_receipt.source_members),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    let mut content_and_image = selected.source_members.clone();
    content_and_image.extend(image_receipt.source_members.clone());
    for (current, incoming) in [
        (&content_and_image, &alternate_receipt.source_members),
        (&alternate_receipt.source_members, &content_and_image),
    ] {
        let merged = prepare_source_reads(current, incoming)
            .expect("committed content supersedes both authentic image wrappers");
        assert!(
            merged
                .removals
                .contains(&SourceReadKey::ImageAggregate(aggregate))
        );
        assert!(
            !merged
                .additions
                .contains_key(&SourceReadKey::ImageAggregate(aggregate))
        );
    }
    let normalized = prepare_source_reads(&BTreeMap::new(), &content_and_image)
        .expect("one incoming receipt normalizes its own superseded image read");
    assert!(
        !normalized
            .additions
            .contains_key(&SourceReadKey::ImageAggregate(aggregate))
    );

    let mut forward_receipt = image_receipt.clone();
    forward_receipt
        .merge_selected(&selected)
        .expect("merge image availability into consumed content");
    assert!(
        !forward_receipt
            .source_members
            .contains_key(&SourceReadKey::ImageAggregate(aggregate))
    );
    assert!(matches!(
        forward_receipt
            .source_members
            .get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(read))
            if Arc::ptr_eq(read.definition(), content.definition())
    ));
    assert!(
        !forward_receipt
            .aggregates
            .iter()
            .any(|(id, _)| *id == aggregate)
    );

    let mut reverse_receipt = selected.clone();
    reverse_receipt
        .merge_selected(&image_receipt)
        .expect("merge the old image availability into completed content");
    assert!(
        !reverse_receipt
            .source_members
            .contains_key(&SourceReadKey::ImageAggregate(aggregate))
    );
    assert!(matches!(
        reverse_receipt
            .source_members
            .get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(read))
            if Arc::ptr_eq(read.definition(), content.definition())
    ));
    assert!(
        !reverse_receipt
            .aggregates
            .iter()
            .any(|(id, _)| *id == aggregate)
    );

    let frozen = construction
        .freeze_selected(&selected)
        .expect("freeze admitted late content");
    assert!(Arc::ptr_eq(
        &frozen.image_records().aggregate_record(aggregate).unwrap(),
        content.definition(),
    ));
    let immutable_source_record = source
        .records()
        .aggregate_record(aggregate)
        .expect("immutable image retains its source aggregate");
    assert!(Arc::ptr_eq(&immutable_source_record, &selected_shell));
    assert!(!Arc::ptr_eq(&immutable_source_record, content.definition()));
}

#[test]
fn equal_valued_changed_default_is_refused_by_its_publication_owner() {
    let owner = SemanticStoreOwner::new();
    let original_default = owner.intern_constant(crate::ConstantValue::Character(65));
    let changed_default = owner.intern_constant(crate::ConstantValue::Integer(65.into()));
    assert_ne!(original_default, changed_default);
    let value_type = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let mut source_draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Completed_Content".into(),
            source_fingerprint: 64160,
        })
        .unwrap();
    let aggregate = source_draft.id();
    let source_identity = AggregateSourceId::new(64160, TextRange::new(0, 40));
    source_draft.set_source(source_identity);
    source_draft.source_body_fingerprint = [93; 32];
    source_draft.source_complete = true;
    let mut fields = MemberProductBuilder::new();
    fields
        .push(AggregateMemberRecord::compiler_owned(
            AggregateMemberId {
                source: source_identity,
                range: TextRange::new(10, 15),
                ordinal: 0,
            },
            "value".into(),
            FieldSpec {
                ty: FieldTypeSpec::Known(value_type),
                initialization: FieldInitializationSpec::DeclaredDefault(original_default),
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: crate::AggregateMemberExposure::Direct,
            },
        ))
        .unwrap();
    source_draft.set_template_fields(fields.finish());
    complete_empty_member_products(source_draft.definition_mut());
    source_draft
        .publish(owner.records().input_receipt())
        .unwrap();
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let records = construction.record_scope().unwrap();
    let selected_source = records
        .aggregate_record(aggregate)
        .expect("selected completed source aggregate");
    assert!(selected_source.source_complete);
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("the construction has not admitted the completed namespace");
    };
    construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending_content)) =
        records.source_content_read(aggregate).unwrap()
    else {
        panic!("the construction has not admitted source content");
    };

    let selected = records.input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| panic!("original completed content: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("original completed content publication");
    };
    construction
        .prepare_source_content(&records, &pending_content, &content)
        .unwrap()
        .commit();

    let mut live_selected = owner.records().input_receipt();
    let default_input = owner
        .records()
        .selected_values([], [changed_default])
        .unwrap();
    live_selected.merge_selected(&default_input).unwrap();
    let mut changed_draft = owner
        .edit_source_members(aggregate, &live_selected)
        .unwrap();
    let mut fields = changed_draft
        .definition()
        .template_fields()
        .expect("source fields")
        .members()
        .to_vec();
    fields[0].payload.initialization = FieldInitializationSpec::DeclaredDefault(changed_default);
    let mut product = MemberProductBuilder::new();
    for field in fields {
        product.push(field).unwrap();
    }
    changed_draft
        .definition_mut()
        .set_template_fields(product.finish());
    let changed_definition = Arc::new(changed_draft.definition().clone());
    assert!(same_source_identity(
        content.definition(),
        changed_definition.as_ref()
    ));
    let Err(refusal) = owner.prepare_source_members(changed_draft, &namespace, &live_selected, &[])
    else {
        panic!("a changed completed default cannot be republished under the same source");
    };
    assert!(matches!(
        refusal.reason,
        SourceMemberPublicationError::Storage(ref storage) if matches!(storage.as_ref(), AggregateWriteError::Internal { aggregate: id, .. } if *id == aggregate)
    ));
    drop(refusal.input);
    assert!(Arc::ptr_eq(
        &owner.records().aggregate_record(aggregate).unwrap(),
        content.definition()
    ));
    assert!(matches!(
        records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(readmitted))
            if Arc::ptr_eq(&readmitted, content.definition())
    ));
}

#[test]
fn context_extent_update_preserves_an_image_source_read() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    records
        .aggregate_record(aggregate)
        .expect("image source aggregate");
    let selected = records.input_receipt();
    assert!(matches!(
        selected
            .source_members
            .get(&SourceReadKey::ImageAggregate(aggregate)),
        Some(SourceRead::ImageAggregate(_))
    ));

    owner
        .aggregates_mut()
        .get_mut(aggregate)
        .expect("live source aggregate")
        .context_extent = Some(crate::ContextExtent::new(
        std::num::NonZeroU64::new(8192).unwrap(),
    ));

    drop(
        owner
            .edit_source_members(aggregate, &selected)
            .expect("context extent is not source namespace identity"),
    );
}

#[test]
fn a_late_slot_completes_without_its_pending_sibling_or_full_content() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, root, member) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let selected = records.input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let original_builder = std::ptr::from_ref(&*draft);
    let later_type = owner.intern_type(Type::Unknown {
        name: "Later".into(),
    });
    let later = AggregateMemberId {
        source: member.source,
        range: TextRange::new(70, 79),
        ordinal: 2,
    };
    let mut product = crate::AggregateBodyMemberBuilder::default();
    for (order, member) in draft
        .definition()
        .body_members()
        .unwrap()
        .members()
        .iter()
        .cloned()
        .enumerate()
    {
        product.push(order as u64, member).unwrap();
    }
    product
        .push(
            3,
            crate::AggregateBodyMemberRecord::TemplateField(
                crate::AggregateMemberRecord::compiler_owned(
                    later,
                    "later".into(),
                    crate::FieldSpec {
                        ty: crate::FieldTypeSpec::Known(later_type),
                        initialization: crate::FieldInitializationSpec::ImplicitDefault,
                        union_tag: None.into(),
                        layout: crate::AggregateMemberLayout {
                            alignment: None,
                            placement: crate::AggregateMemberPlacement::Absent,
                        },
                        exposure: crate::AggregateMemberExposure::Direct,
                    },
                ),
            ),
        )
        .unwrap();
    draft
        .definition_mut()
        .set_body_members(product.finish().unwrap());
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("the original reader has no closed namespace");
    };
    let prepared = owner
        .prepare_source_namespace(draft, &selected)
        .unwrap_or_else(|refusal| panic!("close composed namespace: {:?}", refusal.reason));
    let (SourceMemberPublication::Namespace(namespace), mut draft) =
        publish_construction(&owner, prepared)
    else {
        panic!("closed namespace");
    };
    assert!(std::ptr::eq(original_builder, &*draft));
    construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap()
        .commit();
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let ready = crate::MemberPath::select(&records, root, "ready", origin, None)
        .unwrap()
        .unwrap();
    let ready_type = ready.target_type(&records, None).unwrap();
    let ready_record = records.type_record(ready_type).unwrap();
    let mut search = crate::MemberPathSearch::new(root, "callback".into(), origin);
    let Err(crate::MemberSelectionError::PendingSourceMember(pending)) =
        search.drive(&records, None)
    else {
        panic!("callback is genuinely pending");
    };
    let Some(SourceContentRead::Pending(pending_content)) =
        records.source_content_read(aggregate).unwrap()
    else {
        panic!("the closed namespace is not full content");
    };
    let resolved = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    set_field_type(&mut draft, 1, resolved);
    let selected = records.input_receipt();
    let held = owner.state.stores.lock().unwrap();
    let Err(refusal) = owner.prepare_source_member_slot(draft, &namespace, member, &selected)
    else {
        panic!("occupied storage must refuse without consuming the construction");
    };
    assert!(matches!(
        refusal.reason,
        SourceMemberPublicationError::OwnerBusy
    ));
    draft = refusal.input;
    assert!(std::ptr::eq(original_builder, &*draft));
    drop(held);
    let prepared = owner
        .prepare_source_publication(
            draft,
            SourcePublicationRequest::Slot {
                namespace: &namespace,
                member,
            },
            &selected,
        )
        .unwrap_or_else(|refusal| panic!("late slot: {:?}", refusal.reason));
    let (SourceMemberPublication::Slot(slot), mut draft) = publish_construction(&owner, prepared)
    else {
        panic!("only the requested slot was published");
    };
    assert!(std::ptr::eq(original_builder, &*draft));
    let answer = construction
        .prepare_source_member(&records, &pending, &slot)
        .unwrap()
        .commit();
    search.complete_member(&answer).unwrap();
    assert_eq!(
        search
            .drive(&records, None)
            .unwrap()
            .unwrap()
            .target_type(&records, None)
            .unwrap(),
        resolved
    );
    assert!(Arc::ptr_eq(
        &ready_record,
        &records.type_record(ready_type).unwrap()
    ));
    assert!(matches!(
        records
            .source_member_type(pending.namespace(), later)
            .unwrap(),
        SourceMemberTypeRead::Pending(_),
    ));
    let Err(refusal) = owner.prepare_source_members(
        draft,
        &namespace,
        &records.input_receipt(),
        std::slice::from_ref(&slot),
    ) else {
        panic!("the pending sibling must still prevent full-content publication");
    };
    assert!(
        matches!(
            &refusal.reason,
            SourceMemberPublicationError::PendingMember(id) if **id == later
        ),
        "unexpected pending sibling refusal: {:?}",
        refusal.reason
    );
    draft = refusal.input;
    assert!(std::ptr::eq(original_builder, &*draft));
    set_field_type(
        &mut draft,
        2,
        owner.intern_type(Type::Primitive(PrimitiveType::U64)),
    );
    let (later_slot, mut draft) =
        publish_source_slot(&owner, draft, &namespace, later, &records.input_receipt());
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &records.input_receipt(), &[
            slot.clone(),
            later_slot,
        ])
        .unwrap_or_else(|refusal| panic!("full content: {:?}", refusal.reason));
    let (SourceMemberPublication::Members(full), _finished_builder) =
        publish_construction(&owner, prepared)
    else {
        panic!("full content after both pending slots complete");
    };
    assert_eq!(slot.ty(), full.member(member).unwrap().ty());
    construction
        .prepare_source_content(&records, &pending_content, &full)
        .unwrap()
        .commit();
    let selected = records.input_receipt();
    assert!(
        !selected
            .aggregates
            .iter()
            .any(|(selected_aggregate, _)| *selected_aggregate == aggregate),
        "content admission replaces its whole-record pin with the typed publication read"
    );
    assert!(matches!(
        selected.source_members.get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(publication)) if publication.publication.same_publication(&full)
    ));
    assert!(Arc::ptr_eq(
        &records.aggregate_record(aggregate).unwrap(),
        full.definition()
    ));
    assert_eq!(ready.target_type(&records, None).unwrap(), ready_type);
    assert!(Arc::ptr_eq(
        &ready_record,
        &records.type_record(ready_type).unwrap()
    ));
    assert!(matches!(
        records.source_content_read(aggregate).unwrap(),
        Some(SourceContentRead::Ready(definition)) if Arc::ptr_eq(&definition, full.definition())
    ));
    let selected = records.input_receipt();
    assert!(
        !selected
            .aggregates
            .iter()
            .any(|(selected_aggregate, _)| *selected_aggregate == aggregate),
        "completed source content is retained by its typed publication, not a stale store pin"
    );
    assert!(matches!(
        selected.source_members.get(&SourceReadKey::Content(aggregate)),
        Some(SourceRead::Content(publication)) if publication.publication.same_publication(&full)
    ));
    construction
        .authenticates(&selected)
        .expect("source content receipt belongs to its construction image");
    drop(
        owner
            .edit_source_members(aggregate, &selected)
            .expect("live owner authenticates the completed source content receipt"),
    );
}

#[test]
fn a_member_type_admits_a_new_nominal_source_without_its_content() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, member) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("original closed-namespace request");
    };
    let namespace_read = construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let SourceMemberTypeRead::Pending(pending_member) =
        records.source_member_type(&namespace_read, member).unwrap()
    else {
        panic!("original member type request");
    };

    let unknown = owner.intern_type(Type::Unknown {
        name: "NestedField".into(),
    });
    let mut nested = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Nested".into(),
            source_fingerprint: 64152,
        })
        .unwrap();
    let nested_id = nested.id();
    let nested_source = AggregateSourceId::new(64152, TextRange::new(0, 60));
    nested.set_source(nested_source);
    nested.source_body_fingerprint = [83; 32];
    let identity = AggregateMemberId {
        source: nested_source,
        range: TextRange::new(20, 40),
        ordinal: 0,
    };
    let mut product = MemberProductBuilder::new();
    product
        .push(AggregateMemberRecord::compiler_owned(
            identity,
            "unfinished".into(),
            FieldSpec {
                ty: FieldTypeSpec::Known(unknown),
                initialization: FieldInitializationSpec::ImplicitDefault,
                union_tag: None.into(),
                layout: crate::AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: crate::AggregateMemberExposure::Direct,
            },
        ))
        .unwrap();
    nested.set_template_fields(product.finish());
    complete_empty_member_products(nested.definition_mut());
    nested.publish(owner.records().input_receipt()).unwrap();
    let nested_type = owner.intern_type(Type::Aggregate {
        definition: nested_id,
        arguments: Vec::new(),
    });
    let mut draft = owner
        .edit_source_members(aggregate, &records.input_receipt())
        .unwrap();
    draft
        .definition_mut()
        .set_template_field_type(member, nested_type)
        .unwrap();
    let prepared = owner
        .prepare_source_member_slot(draft, &namespace, member, &records.input_receipt())
        .unwrap_or_else(|refusal| {
            panic!(
                "nominal type is independent of content: {:?}",
                refusal.reason
            )
        });
    let (SourceMemberPublication::Slot(slot), _construction) =
        publish_construction(&owner, prepared)
    else {
        panic!("type-only slot publication");
    };
    construction
        .prepare_source_member(&records, &pending_member, &slot)
        .unwrap()
        .commit();
    let SourceMemberTypeRead::Ready(selected) =
        records.source_member_type(&namespace_read, member).unwrap()
    else {
        panic!("selected nominal type");
    };
    assert_eq!(selected.ty(), nested_type);
    assert_eq!(
        records.aggregate_identity(nested_id),
        Some((
            AggregateKey {
                kind: AggregateKind::Struct,
                qualified_name: "Nested".into(),
                source_fingerprint: 64152
            },
            Some(nested_source),
        ))
    );
    let Some(SourceNamespaceRead::Pending(nested_pending)) =
        records.source_namespace_read(nested_id).unwrap()
    else {
        panic!("the new nominal source retains its own namespace prerequisite");
    };
    assert_eq!(nested_pending.source(), nested_source);
    assert!(records.aggregate_record(nested_id).is_none());
    assert!(records.input_receipt().aggregates.is_empty());
    let prepared = owner
        .prepare_source_namespace(
            owner
                .edit_source_members(nested_id, &records.input_receipt())
                .unwrap(),
            &records.input_receipt(),
        )
        .unwrap_or_else(|refusal| panic!("nested namespace: {:?}", refusal.reason));
    let SourceMemberPublication::Namespace(nested_namespace) = publish(&owner, prepared) else {
        panic!("nested namespace product");
    };
    construction
        .prepare_source_namespace(&records, &nested_pending, &nested_namespace)
        .unwrap()
        .commit();
    assert!(matches!(
        records.source_content_read(nested_id).unwrap(),
        Some(SourceContentRead::Pending(_))
    ));
}

#[test]
fn source_construction_reads_do_not_become_ready_prerequisites() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let consumer = owner.records();
    let original = consumer
        .aggregate_record(aggregate)
        .expect("unfinished source base");
    let observed = consumer.input_receipt();
    let draft = owner.edit_source_members(aggregate, &observed).unwrap();
    let Err(refusal) = owner.prepare_source_namespace(draft, &observed) else {
        panic!("the output shell is not a ready prerequisite of its own producer");
    };
    assert!(matches!(
        refusal.reason, SourceMemberPublicationError::ConstructionInputCaptured(id) if id == aggregate
    ));
    assert!(Arc::ptr_eq(
        &original,
        &owner.records().aggregate_record(aggregate).unwrap()
    ));
    assert!(observed.same_inputs(&consumer.input_receipt()));
    assert_eq!(
        refusal
            .input
            .definition()
            .template_fields()
            .unwrap()
            .members()[0]
            .name,
        "ready"
    );
    let prerequisites = owner.records().input_receipt();
    let prepared = owner
        .prepare_source_namespace(refusal.input, &prerequisites)
        .unwrap_or_else(|refusal| panic!("claim-owned construction: {:?}", refusal.reason));
    assert!(prepared.prerequisite_inputs().aggregates.is_empty());
    publish(&owner, prepared);
    assert!(observed.same_inputs(&consumer.input_receipt()));
}

#[test]
fn source_placement_receipt_refuses_a_changed_nested_layout_before_publication() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, nested, nested_type, u32_type, u64_type, namespace) =
        source_layout_fixture(&owner);
    let (mut draft, selected, offset, owner_size, placed_size) =
        source_layout_inputs(&owner, aggregate, nested_type, u32_type);
    assert_eq!((offset, owner_size, placed_size), (4, 8, 4));
    assert!(
        selected.aggregates.iter().any(|(id, _)| *id == nested),
        "the nested aggregate layout is an authenticated input"
    );
    assert!(
        selected.aggregates.iter().all(|(id, _)| *id != aggregate),
        "the source producer does not pin its own mutable content"
    );
    set_field_type(&mut draft, 2, u32_type);
    let member = draft
        .definition()
        .field_member_at(2)
        .unwrap()
        .unwrap()
        .identity();
    let (slot, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &selected);
    draft.definition_mut().source_complete = true;
    let mut prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[slot])
        .unwrap_or_else(|refusal| panic!("source members: {:?}", refusal.reason));

    replace_nested_tail(&owner, nested, u64_type);
    let refusal = match owner.admit_source_publication(&mut prepared) {
        Err(reason) => reason,
        Ok(admitted) => {
            drop(admitted);
            panic!("a changed nested layout must refuse stale placement publication");
        },
    };
    assert!(matches!(
        refusal,
        SourceMemberPublicationError::Input(SemanticInputError::ChangedAggregate(id))
            if id == nested
    ));
    drop(prepared);
    let current = owner.records().aggregate_record(aggregate).unwrap();
    assert_eq!(
        current.field_member_at(2).unwrap().unwrap().ty(),
        Some(u32_type)
    );
}

#[test]
fn source_placement_receipt_publishes_unchanged_layout_and_own_progress() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, aggregate_type, nested, nested_type, u32_type, _, namespace) =
        source_layout_fixture(&owner);
    let (mut draft, selected, offset, owner_size, placed_size) =
        source_layout_inputs(&owner, aggregate, nested_type, u32_type);
    assert_eq!((offset, owner_size, placed_size), (4, 8, 4));
    assert!(selected.aggregates.iter().any(|(id, _)| *id == nested));
    assert!(selected.aggregates.iter().all(|(id, _)| *id != aggregate));

    // Completing this draft's pending field is producer progress, not a new
    // prerequisite for the placement calculation.
    set_field_type(&mut draft, 2, u32_type);
    let member = draft
        .definition()
        .field_member_at(2)
        .unwrap()
        .unwrap()
        .identity();
    let (slot, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &selected);
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[slot])
        .unwrap_or_else(|refusal| panic!("source members: {:?}", refusal.reason));
    assert!(matches!(
        publish(&owner, prepared),
        SourceMemberPublication::Members(_)
    ));

    let records = owner.records();
    let mut layouts = crate::LayoutStore::new();
    let layout_id = layouts
        .layout_of_records(&records, aggregate_type, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout_id).unwrap();
    assert_eq!(layout.size, 12);
    assert_eq!(
        layout
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.offset))
            .collect::<Vec<_>>(),
        [("anchor", 0), ("view", 4), ("pending", 8)]
    );
}

#[test]
fn source_content_completes_only_the_namespace_authored_placement() {
    let owner = SemanticStoreOwner::new();
    let u32_type = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    let authored = crate::SourceAggregateLayout {
        range: TextRange::new(30, 40),
        value_range: None,
        anchor: Some(crate::SourceAggregateMemberPath {
            owner: Some(0),
            members: Vec::new(),
        }),
        anchor_declaration: Some(crate::SourceDeclarationOwner(7)),
        overlay: false,
    };
    let (aggregate, _) = source_layout_aggregate(&owner, "Placement_Progress", 64163, &[
        ("anchor", u32_type, AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Absent,
        }),
        ("view", u32_type, AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Authored(authored.clone()),
        }),
    ]);
    let selected = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &selected);
    assert!(
        namespace
            .definition()
            .field_member_named("view")
            .unwrap()
            .unwrap()
            .layout()
            .placement
            .is_unresolved_authored()
    );
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.records();
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("namespace has not been admitted to the captured source");
    };
    let namespace_read = construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let namespace_inputs = records.input_receipt();
    let member = namespace
        .definition()
        .field_member_named("view")
        .unwrap()
        .unwrap()
        .identity();
    assert!(matches!(
        records.source_member_type(&namespace_read, member).unwrap(),
        SourceMemberTypeRead::Ready(read) if read.ty() == u32_type
    ));
    let member_inputs = records.input_receipt();

    let selected = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    set_field_layout(&mut draft, "view", AggregateMemberLayout {
        alignment: None,
        placement: crate::AggregateMemberPlacement::ResolvedSource {
            authored: authored.clone(),
            path: AggregateMemberPath::direct(0),
        },
    });
    draft.source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[])
        .unwrap_or_else(|refusal| {
            panic!("same authored placement completes: {:?}", refusal.reason)
        });
    let publication = publish(&owner, prepared);
    assert!(matches!(publication, SourceMemberPublication::Members(_)));
    let completed = owner.records().aggregate_record(aggregate).unwrap();
    let placement = &completed
        .field_member_named("view")
        .unwrap()
        .unwrap()
        .layout()
        .placement;
    assert_eq!(
        placement,
        &crate::AggregateMemberPlacement::ResolvedSource {
            authored,
            path: AggregateMemberPath::direct(0),
        }
    );
    drop(
        owner
            .edit_source_members(aggregate, &namespace_inputs)
            .expect("namespace read survives its authored placement resolution"),
    );
    drop(
        owner
            .edit_source_members(aggregate, &member_inputs)
            .expect("member type read survives its authored placement resolution"),
    );
}

#[test]
fn joining_the_same_namespace_publication_does_not_depend_on_the_snapshot_allocation() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    let select = || {
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let records = construction.records();
        let Some(SourceNamespaceRead::Pending(pending)) =
            records.source_namespace_read(aggregate).unwrap()
        else {
            panic!("the fresh construction has not selected a namespace");
        };
        construction
            .prepare_source_namespace(&records, &pending, &namespace)
            .unwrap()
            .commit();
        records.input_receipt()
    };
    let mut left = select();
    let right = select();
    assert!(
        left.source_members
            .contains_key(&SourceReadKey::Namespace(aggregate))
    );
    left.merge_selected(&right).unwrap();
    assert!(left.same_inputs(&right));
}

#[test]
fn namespace_read_does_not_replace_a_changed_whole_aggregate_receipt() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, member) = source_record(&owner);
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let namespace = close_namespace(&owner, aggregate, &owner.records().input_receipt());
    let source = Arc::new(owner.snapshot());
    let whole_records = source.records();
    let original = whole_records
        .aggregate_record(aggregate)
        .expect("whole aggregate from the immutable source image");
    let mut selected = whole_records.input_receipt();
    let construction = owner
        .construction_for_image(Arc::clone(&source))
        .expect("source image construction");
    let records = construction.records();
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("new image has no namespace facet yet");
    };
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceNamespaceRead::Ready(_)) = records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("namespace facet was not admitted");
    };
    selected
        .merge_selected(&records.input_receipt())
        .expect("whole aggregate and namespace receipts select the same image");
    assert!(
        selected
            .aggregates
            .iter()
            .any(|(id, pinned)| *id == aggregate && Arc::ptr_eq(pinned, &original))
    );
    assert!(
        selected
            .source_members
            .contains_key(&SourceReadKey::Namespace(aggregate))
    );

    let mut draft = owner
        .edit_source_members(aggregate, &owner.records().input_receipt())
        .unwrap();
    set_field_type(&mut draft, 1, u64_type);
    let prepared = owner
        .prepare_source_member_slot(draft, &namespace, member, &owner.records().input_receipt())
        .unwrap_or_else(|refusal| panic!("resolve source member: {:?}", refusal.reason));
    let (SourceMemberPublication::Slot(slot), mut draft) = publish_construction(&owner, prepared)
    else {
        panic!("source member slot was not published");
    };
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &owner.records().input_receipt(), &[slot])
        .unwrap_or_else(|refusal| panic!("complete source content: {:?}", refusal.reason));
    let SourceMemberPublication::Members(content) = publish(&owner, prepared) else {
        panic!("source content was not published");
    };
    let Some(SourceContentRead::Pending(pending_content)) =
        records.source_content_read(aggregate).unwrap()
    else {
        panic!("source content was already present in the selected image");
    };
    construction
        .prepare_source_content(&records, &pending_content, &content)
        .unwrap()
        .commit();

    assert_eq!(
        construction.authenticates(&selected),
        Err(SemanticInputError::ChangedAggregate(aggregate)),
        "the namespace read must not replace the whole aggregate pin"
    );
    assert!(Arc::ptr_eq(
        &original,
        source
            .aggregates()
            .get(aggregate)
            .expect("frozen source record")
    ));
    assert!(Arc::ptr_eq(
        &original,
        &selected
            .aggregates
            .iter()
            .find(|(id, _)| *id == aggregate)
            .expect("whole-record receipt pin")
            .1
    ));
}

#[test]
fn source_content_refuses_a_namespace_only_authored_placement() {
    let owner = SemanticStoreOwner::new();
    let u32_type = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    let authored = crate::SourceAggregateLayout {
        range: TextRange::new(30, 40),
        value_range: None,
        anchor: Some(crate::SourceAggregateMemberPath {
            owner: Some(0),
            members: Vec::new(),
        }),
        anchor_declaration: Some(crate::SourceDeclarationOwner(7)),
        overlay: false,
    };
    let (aggregate, _) = source_layout_aggregate(&owner, "Unresolved_Placement", 64164, &[
        ("anchor", u32_type, AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Absent,
        }),
        ("view", u32_type, AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Authored(authored),
        }),
    ]);
    let selected = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &selected);
    let selected = owner.records().input_receipt();
    let draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let original = std::ptr::from_ref(&*draft);
    let refusal = match owner.prepare_source_members(draft, &namespace, &selected, &[]) {
        Ok(_) => panic!("unresolved source placement cannot be published as content"),
        Err(refusal) => refusal,
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::PendingContent(aggregate)
    );
    assert!(std::ptr::eq(original, &*refusal.input));
}

#[test]
fn source_content_refuses_a_changed_authored_placement_owner() {
    let owner = SemanticStoreOwner::new();
    let u32_type = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    let authored = crate::SourceAggregateLayout {
        range: TextRange::new(30, 40),
        value_range: None,
        anchor: Some(crate::SourceAggregateMemberPath {
            owner: None,
            members: vec!["anchor".into()],
        }),
        anchor_declaration: Some(crate::SourceDeclarationOwner(7)),
        overlay: false,
    };
    let (aggregate, _) = source_layout_aggregate(&owner, "Changed_Placement_Owner", 64165, &[
        ("anchor", u32_type, AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Absent,
        }),
        ("view", u32_type, AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Authored(authored.clone()),
        }),
    ]);
    let namespace_inputs = owner.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &namespace_inputs);
    let selected = owner.records().input_receipt();
    let original = owner.records().aggregate_record(aggregate).unwrap();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let mut changed = authored;
    changed.anchor_declaration = Some(crate::SourceDeclarationOwner(8));
    set_field_layout(&mut draft, "view", AggregateMemberLayout {
        alignment: None,
        placement: crate::AggregateMemberPlacement::ResolvedSource {
            authored: changed,
            path: AggregateMemberPath::direct(0),
        },
    });
    let refusal = match owner.prepare_source_members(draft, &namespace, &selected, &[]) {
        Ok(_) => panic!("source content cannot rewrite the authored anchor owner"),
        Err(refusal) => refusal,
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::NamespaceChanged(aggregate)
    );
    assert!(Arc::ptr_eq(
        &original,
        &owner.records().aggregate_record(aggregate).unwrap()
    ));
}

#[test]
fn source_placement_progress_rejects_absent_changed_and_rewritten_paths() {
    let authored = crate::SourceAggregateLayout {
        range: TextRange::new(30, 40),
        value_range: Some(TextRange::new(34, 39)),
        anchor: Some(crate::SourceAggregateMemberPath {
            owner: Some(0),
            members: vec!["data".into()],
        }),
        anchor_declaration: Some(crate::SourceDeclarationOwner(7)),
        overlay: true,
    };
    let pending = AggregateMemberLayout {
        alignment: Some(8),
        placement: crate::AggregateMemberPlacement::Authored(authored.clone()),
    };
    let resolved = AggregateMemberLayout {
        alignment: Some(8),
        placement: crate::AggregateMemberPlacement::ResolvedSource {
            authored: authored.clone(),
            path: AggregateMemberPath {
                owner: 0,
                members: vec![jai_base::PlacementStep::Field(2)],
            },
        },
    };
    assert!(same_member_layout(&pending, &resolved, true));
    assert!(!same_member_layout(&pending, &resolved, false));

    let absent = AggregateMemberLayout {
        alignment: Some(8),
        placement: crate::AggregateMemberPlacement::Absent,
    };
    assert!(!same_member_layout(&absent, &resolved, true));

    let mut changed_range = authored.clone();
    changed_range.range = TextRange::new(31, 40);
    assert!(!same_member_layout(
        &pending,
        &AggregateMemberLayout {
            alignment: Some(8),
            placement: crate::AggregateMemberPlacement::ResolvedSource {
                authored: changed_range,
                path: AggregateMemberPath {
                    owner: 0,
                    members: vec![jai_base::PlacementStep::Field(2)],
                },
            },
        },
        true
    ));

    let mut changed_anchor = authored.clone();
    changed_anchor.anchor_declaration = Some(crate::SourceDeclarationOwner(8));
    assert!(!same_member_layout(
        &pending,
        &AggregateMemberLayout {
            alignment: Some(8),
            placement: crate::AggregateMemberPlacement::ResolvedSource {
                authored: changed_anchor,
                path: AggregateMemberPath {
                    owner: 0,
                    members: vec![jai_base::PlacementStep::Field(2)],
                },
            },
        },
        true
    ));

    assert!(!same_member_layout(
        &resolved,
        &AggregateMemberLayout {
            alignment: Some(8),
            placement: crate::AggregateMemberPlacement::ResolvedSource {
                authored,
                path: AggregateMemberPath {
                    owner: 0,
                    members: vec![jai_base::PlacementStep::Field(3)],
                },
            },
        },
        true
    ));
}

#[test]
fn explicit_member_scope_withholds_ambient_record_but_preserves_nominal_identity() {
    let owner = SemanticStoreOwner::new();
    let (id, ..) = source_record(&owner);
    let image = Arc::new(owner.snapshot());
    let ordinary = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let root = ordinary.records().aggregate_record(id).unwrap();
    let scoped = owner
        .construction_for_image(image)
        .unwrap()
        .with_explicit_member_aggregate(id)
        .unwrap();
    let fork = scoped.fork_for_image().unwrap();
    for records in [scoped.record_scope().unwrap(), fork.record_scope().unwrap()] {
        assert_eq!(
            records.aggregate_identity(id),
            Some((root.key.clone(), root.source))
        );
        assert!(records.aggregate_record(id).is_none());
        assert!(records.source_namespace_read(id).unwrap().is_none());
        assert!(matches!(
            records.closed_source_content_read(id),
            Err(SemanticInputError::UnselectedMemberAccess(aggregate)) if aggregate == id
        ));
        assert!(
            records
                .aggregate_records()
                .iter()
                .all(|record| record.id != id)
        );
        assert!(
            records
                .fork_aggregate_probe()
                .unwrap()
                .aggregate_record(id)
                .is_none()
        );
    }
    assert!(scoped.records().aggregate_record(id).is_none());
}

#[test]
fn pending_candidate_field_resumes_only_in_its_original_ordinary_view() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, root, member) = source_record(&owner);
    let ty = owner.intern_type(Type::Primitive(PrimitiveType::Bool));
    let image = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let inputs = construction.records().input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &inputs).unwrap();
    let mut fields = MemberProductBuilder::new();
    for mut field in draft
        .definition()
        .template_fields()
        .unwrap()
        .iter()
        .cloned()
    {
        if field.identity == member {
            field.payload.ty = FieldTypeSpec::AwaitingOwner;
        }
        fields.push(field).unwrap();
    }
    draft.set_template_fields(fields.finish());
    let namespace = draft.selected_member_namespace(root, &inputs).unwrap();
    construction
        .admit_selected_member_namespace(&namespace)
        .unwrap();
    let records = construction.record_scope().unwrap();
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let mut search = crate::MemberPathSearch::new(root, "callback".into(), origin);
    assert!(matches!(search.drive(&records, None),
        Err(crate::MemberSelectionError::PendingMember { aggregate: found, member: field })
            if found == aggregate && field == member));
    let pending = search
        .pending_selected_field(&records, aggregate, member)
        .unwrap()
        .unwrap();
    assert!(pending.selects_namespace(&namespace));
    assert!(search.complete_selected_field(&records, &pending).is_err());

    let explicit = owner
        .construction_for_image(image)
        .unwrap()
        .with_explicit_member_aggregate(aggregate)
        .unwrap();
    explicit
        .admit_selected_member_namespace(&namespace)
        .unwrap();
    explicit
        .expose_explicit_member_namespace(&namespace)
        .unwrap();
    let explicit_records = explicit.record_scope().unwrap();
    let mut explicit_search = crate::MemberPathSearch::new(root, "callback".into(), origin);
    assert!(matches!(
        explicit_search.drive(&explicit_records, None),
        Err(crate::MemberSelectionError::PendingMember { .. })
    ));
    assert!(
        explicit_search
            .pending_selected_field(&explicit_records, aggregate, member)
            .unwrap()
            .is_none()
    );

    let ty_read = owner.records().selected_values([ty], []).unwrap();
    let selected = owner
        .select_member_type(&namespace, member, Some(ty), [&ty_read])
        .unwrap();
    construction.admit_selected_member_type(&selected).unwrap();
    explicit.admit_selected_member_type(&selected).unwrap();
    assert!(
        matches!(search.complete_selected_field(&explicit_records, &pending),
        Err(crate::MemberSelectionError::SemanticInput(SemanticInputError::UnselectedMemberAccess(found)))
            if found == aggregate)
    );
    search.complete_selected_field(&records, &pending).unwrap();
    let path = search.drive(&records, None).unwrap().unwrap();
    assert_eq!(path.target_type(&records, None).unwrap(), ty);
    assert!(!records.input_receipt().contains_source_content(aggregate));
}

#[test]
fn guarded_member_search_refuses_before_namespace_and_observes_a_miss() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, root, _) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let mut search = crate::MemberPathSearch::new(root, "not_a_member".into(), origin);
    assert!(matches!(
        search.drive_with_namespace_access(&records, |ty, id| {
            assert_eq!((ty, id), (root, aggregate));
            Err("offer not admitted")
        }),
        Err("offer not admitted")
    ));
    // A refused offer is distinct from the source's actual pending namespace.
    let mut observations = Vec::new();
    let mut allow = |ty, id| {
        observations.push((ty, id));
        Ok::<_, std::convert::Infallible>(())
    };
    let Err(crate::MemberSelectionError::PendingSourceNamespace(pending)) = search
        .drive_with_namespace_access(&records, &mut allow)
        .unwrap()
    else {
        panic!("the original namespace should still be pending");
    };
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    assert!(matches!(
        search
            .drive_with_namespace_access(&records, &mut allow)
            .unwrap(),
        Ok(None)
    ));
    assert_eq!(observations, [(root, aggregate), (root, aggregate)]);
}

#[test]
fn pending_member_admission_keeps_original_image_and_freezes_exact_slot() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, root, member) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let records = construction.record_scope().unwrap();
    let old = construction
        .freeze_selected(&records.input_receipt())
        .unwrap();
    let Some(SourceNamespaceRead::Pending(pending_namespace)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("source namespace must await its closed product");
    };
    let namespace = close_namespace(&owner, aggregate, &records.input_receipt());
    let prepared = construction
        .prepare_source_namespace(&records, &pending_namespace, &namespace)
        .unwrap();
    let namespace_read = prepared.commit();
    let origin = crate::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };
    let ready = crate::MemberPath::select(&records, root, "ready", origin, None)
        .unwrap()
        .unwrap();
    let ready_type = ready.target_type(&records, None).unwrap();
    let mut search = crate::MemberPathSearch::new(root, "callback".into(), origin);
    let Err(crate::MemberSelectionError::PendingSourceMember(pending)) =
        search.drive(&records, None)
    else {
        panic!("actual source member path must retain its pending slot");
    };
    assert_eq!(pending.member(), member);
    let selected = records.input_receipt();
    assert!(selected.aggregates.is_empty());
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let resolved = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    set_field_type(&mut draft, 1, resolved);
    let prepared = owner
        .prepare_source_member_slot(draft, &namespace, member, &selected)
        .unwrap_or_else(|refusal| panic!("member publication: {:?}", refusal.reason));
    let SourceMemberPublication::Slot(returned) = publish(&owner, prepared) else {
        panic!("completed source member slot");
    };
    let SemanticConstructionBacking::Image { member_facets, .. } = &construction.backing else {
        panic!("original image construction");
    };
    let borrowed = member_facets.lock().unwrap();
    assert!(matches!(
        construction.prepare_source_member(&records, &pending, &returned),
        Err(SemanticInputError::BorrowUnavailable),
    ));
    drop(borrowed);
    let prepared = construction
        .prepare_source_member(&records, &pending, &returned)
        .unwrap();
    drop(prepared);
    assert!(matches!(
        records.source_member_type(&namespace_read, member).unwrap(),
        SourceMemberTypeRead::Pending(_),
    ));
    let preparation = construction
        .prepare_source_member(&records, &pending, &returned)
        .unwrap();
    let resolved_member = preparation.commit();
    search.complete_member(&resolved_member).unwrap();
    assert_eq!(resolved_member.ty(), resolved);
    assert_eq!(ready.target_type(&records, None).unwrap(), ready_type);
    let path = search.drive(&records, None).unwrap().unwrap();
    assert_eq!(path.target_type(&records, None).unwrap(), resolved);
    assert_eq!(
        crate::MemberPath::new(root)
            .append(&records, &path, None)
            .unwrap()
            .target_type(&records, None)
            .unwrap(),
        resolved,
    );
    let frozen = construction
        .freeze_selected(&records.input_receipt())
        .unwrap();
    drop(records);
    drop(construction);
    assert_eq!(
        old.image_records()
            .aggregate_record(aggregate)
            .unwrap()
            .field_member_at(1)
            .unwrap()
            .unwrap()
            .ty(),
        Some(owner.intern_type(Type::Unknown {
            name: "Callback".into(),
        }))
    );
    let SourceRead::Member(selected) = frozen
        .aggregate_pins
        .source
        .get(&SourceReadKey::Member(aggregate, member))
        .unwrap()
    else {
        panic!("sealed completed input retains its selected member answer");
    };
    assert_eq!(selected.ty(), resolved);
    let captured = frozen.image_records();
    assert_eq!(path.target_type(&captured, None).unwrap(), resolved);
    assert_eq!(
        crate::MemberPath::new(root)
            .append(&captured, &path, None)
            .unwrap()
            .target_type(&captured, None)
            .unwrap(),
        resolved,
    );
    assert!(namespace.same_publication(returned.namespace()));
}

#[test]
fn source_publication_refuses_a_changed_body_identity() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, ..) = source_record(&owner);
    let selected = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    draft.definition_mut().source_body_fingerprint = [38; 32];
    let original_draft = std::ptr::from_ref(&*draft);

    let Err(refusal) = owner.prepare_source_namespace(draft, &selected) else {
        panic!("changed source-body identity must refuse namespace publication");
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::NamespaceChanged(aggregate)
    );
    assert!(std::ptr::eq(original_draft, &*refusal.input));
    assert_eq!(
        owner
            .records()
            .aggregate_record(aggregate)
            .unwrap()
            .source_body_fingerprint,
        [37; 32]
    );
}

#[test]
fn source_publication_refuses_changed_ready_member_and_returns_original_draft() {
    let owner = SemanticStoreOwner::new();
    let (aggregate, _, member) = source_record(&owner);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let selected = construction.records().input_receipt();
    let namespace = close_namespace(&owner, aggregate, &selected);
    let mut draft = owner.edit_source_members(aggregate, &selected).unwrap();
    let changed = owner.intern_type(Type::Primitive(PrimitiveType::U16));
    let completed = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    set_field_type(&mut draft, 0, changed);
    set_field_type(&mut draft, 1, completed);
    let refusal = match owner.prepare_source_members(draft, &namespace, &selected, &[]) {
        Err(refusal) => refusal,
        Ok(_) => panic!("changing an already ready sibling must refuse publication"),
    };
    assert_eq!(
        refusal.reason,
        SourceMemberPublicationError::NamespaceChanged(aggregate)
    );
    let mut draft = refusal.input;
    set_field_type(
        &mut draft,
        0,
        owner.intern_type(Type::Primitive(PrimitiveType::S32)),
    );
    let (slot, mut draft) = publish_source_slot(&owner, draft, &namespace, member, &selected);
    draft.definition_mut().source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &selected, &[slot])
        .unwrap_or_else(|refusal| panic!("original draft retry: {:?}", refusal.reason));
    assert!(matches!(
        publish(&owner, prepared),
        SourceMemberPublication::Members(_)
    ));
}

#[test]
fn direct_source_shape_admits_only_its_issued_namespace_without_observing_it() {
    let owner = SemanticStoreOwner::new();
    let (id, ty, _) = source_record(&owner);
    let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let inputs = owner.records().input_receipt();
    let writer = || {
        let mut writer = owner.edit_source_members(id, &inputs).unwrap();
        set_field_type(&mut writer, 1, scalar);
        writer
    };
    let abandoned = writer().selected_member_namespace(ty, &inputs).unwrap();
    let writer = writer();
    let detached = writer.selected_member_namespace(ty, &inputs).unwrap();
    let prepared = owner
        .prepare_source_namespace(writer, &inputs)
        .unwrap_or_else(|refusal| panic!("namespace: {:?}", refusal.reason));
    let issued = prepared.selected_member_namespace(ty).unwrap();
    let (_, mut writer) = publish_construction(&owner, prepared);
    let after_publication = writer.selected_member_namespace(ty, &inputs).unwrap();
    let shape = writer.seal_source_member_shape(ty, &inputs).unwrap();
    assert!(shape.uses_namespace(&issued));
    assert!(
        !shape.selects_namespace(),
        "writer provenance is not an observed read"
    );
    let receiver = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    receiver.admit_selected_member_shape(&shape).unwrap();
    for different in [&abandoned, &detached, &after_publication] {
        assert_eq!(different.definition(), issued.definition());
        assert!(!shape.uses_namespace(different));
        assert!(
            matches!(receiver.admit_selected_member_namespace(different), Err(SemanticInputError::ChangedAggregate(rejected)) if rejected == id)
        );
    }
    receiver.admit_selected_member_namespace(&issued).unwrap();
}

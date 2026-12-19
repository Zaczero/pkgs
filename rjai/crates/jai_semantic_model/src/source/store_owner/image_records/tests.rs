use super::*;

#[test]
fn executable_nominal_enum_does_not_export_available_member_records() {
    let owner = SemanticStoreOwner::new();
    let underlying = owner.intern_type(Type::Primitive(crate::PrimitiveType::U8));
    let value = owner.intern_constant(ConstantValue::Integer(7.into()));
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: crate::AggregateKind::Enum,
            qualified_name: "Stored_Procedure_Mode".into(),
            source_fingerprint: 437,
        })
        .unwrap();
    let id = draft.id();
    let range = jai_base::TextRange::new(0, 1);
    let source = crate::AggregateSourceId::new(437, range);
    crate::test_support::complete_empty_member_products(draft.definition_mut());
    let mut members = crate::EnumMemberBuilder::new();
    members
        .push(crate::AggregateMemberRecord::compiler_owned(
            crate::AggregateMemberId {
                source,
                range,
                ordinal: 0,
            },
            "READY".into(),
            crate::EnumValue { value },
        ))
        .unwrap();
    draft.definition_mut().underlying = Some(underlying);
    draft.definition_mut().enum_members = crate::EnumMemberPublication::complete(members);
    draft.definition_mut().source_complete = true;
    draft.publish(owner.records().input_receipt()).unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let image = owner.snapshot();
    let original = image.aggregates().get(id).unwrap();
    let records = image.image_records();
    let types = BTreeSet::from([ty, underlying]);
    let demanded = BTreeSet::from([id]);
    let nominal = records
        .selected_execution_stores(&types, &BTreeSet::new(), &demanded, &BTreeSet::new())
        .unwrap();
    let nominal_records = nominal.records();
    assert!(nominal_records.retains_nominal_only(id));
    assert!(nominal_records.aggregate_record(id).is_none());
    assert_eq!(
        nominal_records.aggregate_identity(id),
        records.aggregate_identity(id)
    );
    assert!(nominal_records.constant_record(value).is_none());

    let concrete = records
        .selected_execution_stores(&types, &BTreeSet::from([value]), &demanded, &demanded)
        .unwrap();
    assert!(!concrete.records().retains_nominal_only(id));
    // Computing the concrete shape must not grant the nominal projection
    // access through a previously populated layout store.
    let target = crate::TargetSpec::linux_x86_64();
    let mut layouts = crate::LayoutStore::new();
    layouts
        .layout_of_image(&concrete.image_records(), ty, &target)
        .unwrap();
    assert!(matches!(
        layouts
            .layout_of_image(&nominal.image_records(), ty, &target)
            .unwrap_err()
            .root_cause(),
        crate::LayoutError::MissingAggregate(_)
    ));
    let actual = concrete.aggregates().get(id).unwrap();
    assert!(Arc::ptr_eq(actual, original));
    assert_eq!(actual.enum_member_value("READY").unwrap(), Some(value));
    assert_eq!(
        concrete.constants().get(value),
        image.constants().get(value)
    );
    assert!(matches!(
        nominal.image_records().selected_execution_stores(&types, &BTreeSet::new(), &demanded, &demanded),
        Err(SemanticInputError::MissingAggregate(actual)) if actual == id
    ));
}

#[test]
fn executable_layout_fingerprint_uses_exact_nominal_signature() {
    use crate::{
        AggregateKind, CallingConvention, LayoutStore, PrimitiveType, ProcedureParameter,
        ProcedureParameterPolicy, TargetSpec,
    };

    let owner = SemanticStoreOwner::new();
    let underlying = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let mode = |name| {
        let mut draft = owner
            .reserve_aggregate(crate::AggregateKey {
                kind: AggregateKind::Enum,
                qualified_name: name,
                source_fingerprint: 441,
            })
            .unwrap();
        let id = draft.id();
        draft.set_source(crate::AggregateSourceId::compiler_abi(
            441,
            jai_base::TextRange::new(0, 1),
            AggregateKind::Enum,
            &draft.definition().key.qualified_name,
        ));
        let definition = draft.definition_mut();
        crate::test_support::complete_empty_member_products(definition);
        definition.underlying = Some(underlying);
        definition.enum_members =
            crate::EnumMemberPublication::complete(crate::EnumMemberBuilder::new());
        definition.source_complete = true;
        draft.publish(owner.records().input_receipt()).unwrap();
        let ty = owner.intern_type(Type::Aggregate {
            definition: id,
            arguments: Vec::new(),
        });
        (id, ty)
    };
    let (a, mode_a) = mode("Mode_A".into());
    let (b, mode_b) = mode("Mode_B".into());
    let callable = |ty, calling_convention| {
        owner.intern_type(Type::Procedure {
            parameters: vec![ProcedureParameter {
                name: None,
                ty,
                default_source: None,
                using: false,
                policy: ProcedureParameterPolicy::Runtime,
            }],
            returns: Vec::new(),
            return_names: Vec::new(),
            directives: Default::default(),
            must_returns: Vec::new(),
            generic_parameters: Vec::new(),
            calling_convention,
            context: false,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        })
    };
    let same = callable(mode_a, CallingConvention::Jai);
    let different_mode = callable(mode_b, CallingConvention::Jai);
    let different_abi = callable(mode_a, CallingConvention::C);
    let types = BTreeSet::from([
        underlying,
        mode_a,
        mode_b,
        same,
        different_mode,
        different_abi,
    ]);
    let complete = owner.snapshot();
    let selected = |demand| {
        complete
            .image_records()
            .selected_execution_stores(&types, &BTreeSet::new(), &demand, &BTreeSet::new())
            .unwrap()
    };
    let nominal = selected(BTreeSet::from([a, b]));
    let missing = selected(BTreeSet::from([b]));
    assert!(nominal.aggregates().get(a).is_none());
    assert!(nominal.records().retains_nominal_only(a));
    assert!(missing.image_records().aggregate_identity(a).is_none());

    let fingerprint = |image: &SemanticStoresImage, ty| {
        let mut layouts = LayoutStore::new();
        let id = layouts
            .layout_of(
                image.types(),
                image.aggregates(),
                ty,
                &TargetSpec::linux_x86_64(),
            )
            .unwrap();
        let layout = layouts.get(id).unwrap();
        (
            (layout.size, layout.align),
            layouts.stable_fingerprint(id, image.types(), image.aggregates()),
            layouts.stable_fingerprint_for_image(id, image),
        )
    };
    let (geometry, legacy, full) = fingerprint(&complete, same);
    assert_eq!(legacy, full);
    assert!(full.is_some());
    assert_eq!(fingerprint(&nominal, same), (geometry, None, full));
    for changed in [different_mode, different_abi] {
        let (actual, raw, selected) = fingerprint(&nominal, changed);
        assert_eq!(actual, geometry);
        assert!(raw.is_none());
        assert!(selected.is_some());
        assert_ne!(selected, full);
    }
    assert_eq!(fingerprint(&missing, same), (geometry, None, None));
}

#[test]
fn emitted_array_descriptor_retains_nominal_element_without_layout() {
    let (owner, mut image, id, element, descriptors) = emitted_array_element_fixture();
    let record = image.image_records().aggregate_record(id).unwrap();
    let mut source = image.source.as_ref().clone();
    Arc::make_mut(&mut source.stores).aggregates =
        AggregateStore::from_selected_records(BTreeMap::new(), source.aggregates());
    image.source = Arc::new(source);
    image.nominal_shells.insert_missing(id, &record);
    let records = image.image_records();
    assert!(records.aggregate_record(id).is_none());
    let identity = records.aggregate_identity(id).unwrap();
    let selected = records.selected_values([], []).unwrap();
    for descriptor in descriptors {
        let body = image
            .project_emitted_body_data(
                &owner,
                &selected,
                [descriptor],
                [],
                BTreeSet::from([descriptor]),
                BTreeSet::new(),
            )
            .expect("an inline descriptor does not require its element layout");
        assert!(body.records().type_record(element).is_some());
        assert_eq!(
            body.records().aggregate_identity(id),
            Some(identity.clone())
        );
        assert!(body.records().retains_projected_nominal_only(id));
        assert!(body.records().aggregate_layout_record(id).is_none());
        // A ProjectIndex place independently roots its element type; descriptive
        // consumers independently root the complete descriptor type.
        for (inline, descriptive) in [
            (BTreeSet::from([descriptor, element]), BTreeSet::new()),
            (BTreeSet::new(), BTreeSet::from([descriptor])),
            // An inline mention of the same type cannot discharge a full read.
            (BTreeSet::from([descriptor]), BTreeSet::from([descriptor])),
        ] {
            assert!(matches!(
                image.project_emitted_body_data(&owner, &selected, [descriptor], [], inline, descriptive),
                Err(SemanticInputError::MissingAggregate(missing)) if missing == id
            ));
        }
    }
}

#[test]
fn emitted_array_access_retains_required_element_layout() {
    let (owner, image, id, element, descriptors) = emitted_array_element_fixture();
    let records = image.image_records();
    let selected = records.selected_values([], []).unwrap();
    let expected = records.aggregate_layout_record(id).unwrap();
    for descriptor in descriptors {
        let body = image
            .project_emitted_body_data(
                &owner,
                &selected,
                [descriptor],
                [],
                BTreeSet::from([descriptor, element]),
                BTreeSet::new(),
            )
            .expect("an indexed element retains the required layout");
        assert!(body.concrete_aggregate_ids().eq([id]));
        assert!(Arc::ptr_eq(
            &body
                .records()
                .for_body_layout()
                .aggregate_layout_record(id)
                .unwrap(),
            &expected,
        ));
    }
}

fn emitted_array_element_fixture() -> (
    SemanticStoreOwner,
    SemanticConstructionImage,
    AggregateId,
    TypeId,
    [TypeId; 2],
) {
    let owner = SemanticStoreOwner::new();
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Array_Element".into(),
            source_fingerprint: 230,
        })
        .unwrap();
    let id = draft.id();
    crate::test_support::complete_empty_member_products(draft.definition_mut());
    draft.definition_mut().source_complete = true;
    draft.publish(owner.records().input_receipt()).unwrap();
    let element = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let descriptors = [
        owner.intern_type(Type::ArrayView { element }),
        owner.intern_type(Type::ResizableArray { element }),
    ];
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    (owner, image, id, element, descriptors)
}

#[test]
fn executable_body_data_supplies_only_demanded_aggregate_records() {
    let owner = SemanticStoreOwner::new();
    let entry = owner.snapshot();
    let mut initial = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Body_Only".into(),
            source_fingerprint: 23,
        })
        .unwrap();
    let id = initial.id();
    crate::test_support::complete_empty_member_products(initial.definition_mut());
    initial.definition_mut().source_complete = true;
    initial.publish(owner.records().input_receipt()).unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let pointer = owner.intern_type(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    let capture = || {
        owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap()
            .seal()
            .unwrap()
    };
    let backing = capture();
    let input = backing.image_records().selected_values([], []).unwrap();
    let body = Arc::new(
        backing
            .project_value_data(&owner, &input, [ty], [])
            .unwrap(),
    );
    let demand = BTreeSet::from([id]);
    // Values are already admitted by the graph owner; this tests the body-only layout seam.
    let types = BTreeSet::new();
    let bodies = [Arc::clone(&body)];
    let transferred = entry
        .image_records()
        .with_executable_bodies(&bodies)
        .unwrap()
        .selected_execution_stores(&types, &BTreeSet::new(), &demand, &demand)
        .unwrap();
    let original = body.records().aggregate_record(id).unwrap();
    assert!(Arc::ptr_eq(
        &transferred.image_records().aggregate_record(id).unwrap(),
        &original
    ));

    // Model inconsistent immutable inputs, not a legal edit of the original
    // completed source definition (which the source writer refuses).
    let mut replacement = original.as_ref().clone();
    replacement.notes.push("replacement".into());
    let replacement = Arc::new(replacement);
    let mut receiver = owner.snapshot();
    Arc::make_mut(&mut receiver.stores).aggregates = AggregateStore::from_selected_records(
        [(id, Arc::clone(&replacement))].into_iter().collect(),
        receiver.aggregates(),
    );
    let receiver = owner
        .construction_for_image(Arc::new(receiver))
        .unwrap()
        .seal()
        .unwrap();
    assert!(Arc::ptr_eq(
        &receiver.image_records().aggregate_record(id).unwrap(),
        &replacement
    ));
    let mut nominal_backing = backing.clone();
    let mut nominal_source = nominal_backing.source.as_ref().clone();
    Arc::make_mut(&mut nominal_source.stores).aggregates =
        AggregateStore::from_selected_records(BTreeMap::new(), nominal_source.aggregates());
    nominal_backing.source = Arc::new(nominal_source);
    nominal_backing.nominal_shells = NominalShells::default();
    nominal_backing.nominal_shells.insert_missing(id, &original);
    assert!(
        nominal_backing
            .image_records()
            .aggregate_record(id)
            .is_none()
    );
    let empty = nominal_backing
        .image_records()
        .selected_values([], [])
        .unwrap();
    let nominal_body = Arc::new(
        nominal_backing
            .project_emitted_body_data(
                &owner,
                &empty,
                [pointer],
                [],
                BTreeSet::from([pointer]),
                BTreeSet::new(),
            )
            .unwrap(),
    );
    assert!(
        matches!(nominal_backing.project_emitted_body_data(&owner, &empty, [pointer], [], BTreeSet::from([ty]), BTreeSet::new()), Err(SemanticInputError::MissingAggregate(actual)) if actual == id)
    );
    let mut nominal_receiver = nominal_backing.clone();
    nominal_receiver.nominal_shells = NominalShells::default();
    let body_only = nominal_receiver
        .image_records()
        .with_executable_bodies(&[Arc::clone(&nominal_body)])
        .unwrap();
    let stores = body_only
        .selected_execution_stores(&types, &BTreeSet::new(), &demand, &BTreeSet::new())
        .unwrap();
    assert!(stores.image_records().aggregate_record(id).is_none());
    let returned = SemanticConstructionImage::from_sealed_execution_stores(&stores).unwrap();
    assert!(returned.image_records().aggregate_record(id).is_none());
    assert!(Arc::ptr_eq(
        &returned
            .image_records()
            .nominal_aggregate_record(id)
            .unwrap(),
        &original
    ));
    assert!(
        body_only
            .selected_execution_stores(&types, &BTreeSet::new(), &demand, &demand)
            .is_err()
    );
    let with_nominal_body = receiver
        .image_records()
        .with_executable_bodies(&[nominal_body])
        .unwrap();
    let chosen = with_nominal_body
        .selected_execution_stores(&types, &BTreeSet::new(), &demand, &demand)
        .unwrap();
    assert!(Arc::ptr_eq(
        &chosen.image_records().aggregate_record(id).unwrap(),
        &replacement
    ));
    let dereferenced_body = Arc::new(
        backing
            .project_emitted_body_data(
                &owner,
                &input,
                [pointer],
                [],
                BTreeSet::from([ty]),
                BTreeSet::new(),
            )
            .unwrap(),
    );
    let with_dereferenced_body = receiver
        .image_records()
        .with_executable_bodies(&[dereferenced_body])
        .unwrap();
    assert!(matches!(
        with_dereferenced_body.selected_execution_stores(&types, &BTreeSet::new(), &demand, &demand),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id
    ));
    let records = receiver
        .image_records()
        .with_executable_bodies(&bodies)
        .unwrap();
    assert!(matches!(
        records.selected_execution_stores(&types, &BTreeSet::new(), &demand, &demand),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id
    ));
    // An unused checking selection is not a required layout conflict.
    records
        .selected_execution_stores(
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .unwrap();

    let later_input = receiver.image_records().selected_values([], []).unwrap();
    let later = Arc::new(
        receiver
            .project_value_data(&owner, &later_input, [ty], [])
            .unwrap(),
    );
    let competing = [body, later];
    let records = entry
        .image_records()
        .with_executable_bodies(&competing)
        .unwrap();
    assert!(matches!(
        records.selected_execution_stores(&types, &BTreeSet::new(), &demand, &demand),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id
    ));
    records
        .selected_execution_stores(&types, &BTreeSet::new(), &demand, &BTreeSet::new())
        .unwrap();
}
use crate::PrimitiveType;

#[test]
fn primitive_any_projection_requires_an_issued_grant_even_with_canonical_records() {
    let owner = SemanticStoreOwner::new();
    let any = owner.intern_type(Type::Primitive(PrimitiveType::Any));
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let pointer = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let info = owner.aggregates_mut().declare(crate::AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Type_Info".into(),
        source_fingerprint: 0,
    });
    let info = owner.intern_type(Type::Aggregate {
        definition: info,
        arguments: Vec::new(),
    });
    let info_pointer = owner.intern_type(Type::Pointer {
        pointee: info,
        typed: true,
    });
    let canonical = owner.aggregates_mut().declare(crate::AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Any_Struct".into(),
        source_fingerprint: 0,
    });
    owner.intern_type(Type::Aggregate {
        definition: canonical,
        arguments: Vec::new(),
    });
    {
        let mut aggregates = owner.aggregates_mut();
        let definition = aggregates.get_mut(canonical).unwrap();
        let fields = crate::compiler_owned_field_records(definition, [
            (
                "type".into(),
                crate::default_field(info_pointer),
                Vec::new(),
            ),
            (
                "value_pointer".into(),
                crate::default_field(pointer),
                Vec::new(),
            ),
        ]);
        definition.set_template_fields(fields);
        crate::complete_empty_member_products(definition);
        definition.source_complete = true;
    }
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = image.image_records().selected_values([], []).unwrap();
    assert!(matches!(
        image.project_execution_data(&owner, &selected, [any], [], &[]),
        Err(ExecutionProjectionError::PendingRepresentation(
            PrimitiveType::Any
        ))
    ));
}

#[test]
fn primitive_any_projection_rejects_an_equal_spelled_user_aggregate() {
    let owner = SemanticStoreOwner::new();
    let any = owner.intern_type(Type::Primitive(PrimitiveType::Any));
    let user = owner.aggregates_mut().declare(crate::AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Any_Struct".into(),
        source_fingerprint: 19,
    });
    let user_type = owner.intern_type(Type::Aggregate {
        definition: user,
        arguments: Vec::new(),
    });
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = image.image_records().selected_values([], []).unwrap();
    assert!(matches!(
        image.project_execution_data(&owner, &selected, [any, user_type], [], &[]),
        Err(ExecutionProjectionError::PendingRepresentation(
            PrimitiveType::Any
        ))
    ));
}

#[test]
fn value_receipts_rebind_only_across_the_same_record_owner() {
    let owner = SemanticStoreOwner::new();
    let (ty, constant) = {
        let mut construction = owner.construction();
        (
            construction.intern_type(Type::Primitive(PrimitiveType::S32)),
            construction.intern_constant(ConstantValue::Integer(37.into())),
        )
    };
    let image = Arc::new(owner.snapshot());
    let source = owner.construction_for_image(Arc::clone(&image)).unwrap();
    let image_receipt = source.records().selected_values([ty], [constant]).unwrap();
    owner.intern_type(Type::Primitive(PrimitiveType::U8));

    let current = owner.records();
    let rebound = image_receipt.reselect_values(&current).unwrap();
    assert!(image_receipt.same_value_records(&rebound));
    assert!(!image_receipt.same_inputs(&rebound));
    assert_eq!(current.authenticates(&rebound), Ok(()));

    let other = SemanticStoreOwner::new();
    assert!(matches!(
        image_receipt.reselect_values(&other.records()),
        Err(SemanticInputError::DifferentOwner)
    ));
}

#[test]
fn nominal_result_projection_requires_the_producers_selected_records() {
    let owner = SemanticStoreOwner::new();
    let underlying = owner.intern_type(Type::Primitive(crate::PrimitiveType::S64));
    crate::test_fixtures::enum_record(&owner, "Choice", underlying, &[("FIRST", 37)]);
    let definition = owner
        .read()
        .aggregates
        .find_named(crate::AggregateKind::Enum, "Choice")
        .unwrap();
    let nominal = owner.intern_type(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let pointer = owner.intern_type(Type::Pointer {
        pointee: nominal,
        typed: true,
    });
    let token = owner.intern_constant(ConstantValue::Type(pointer));
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let records = image.image_records();

    let empty = records.selected_values([], []).unwrap();
    assert!(matches!(
        image.project_selected_nominal_values(&empty, [pointer], []),
        Err(SemanticInputError::MissingType(_))
    ));
    let values_only = records.selected_values([pointer], [token]).unwrap();
    assert!(
        matches!(image.project_selected_nominal_values(&values_only, [], [token]),
        Err(SemanticInputError::MissingAggregate(id)) if id == definition)
    );
    let mut original = records.selected_nominal_types([pointer]).unwrap();
    original.merge_selected(&values_only).unwrap();
    let projected = image
        .project_selected_nominal_values(&original, [], [token])
        .unwrap();
    assert!(projected.type_ids().any(|ty| ty == nominal));
    assert!(projected.constant_ids().any(|value| value == token));
    assert!(projected.aggregate_ids().next().is_none());
    assert!(projected.source_members.values().next().is_none());
    assert!(matches!(
        image.project_value_data(&SemanticStoreOwner::new(), &projected, [], []),
        Err(SemanticInputError::DifferentOwner)
    ));
    let binder = image
        .project_value_data(&owner, &projected, [], [])
        .unwrap();
    assert!(binder.receipt().type_ids().any(|ty| ty == pointer));
    assert!(binder.receipt().constant_ids().any(|value| value == token));
    assert!(binder.receipt().aggregate_ids().next().is_none());
    let physical = image
        .project_value_data(&owner, &projected, [nominal], [])
        .unwrap();
    assert!(
        physical
            .receipt()
            .aggregate_ids()
            .any(|id| id == definition)
    );
}

#[test]
fn producer_admission_joins_distinct_original_nominals_across_images() {
    let owner = SemanticStoreOwner::new();
    let declare = |kind, name: &str, fingerprint| {
        let id = owner.declare_aggregate(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        let ty = owner.intern_type(Type::Aggregate {
            definition: id,
            arguments: Vec::new(),
        });
        (id, ty)
    };
    let (parent, parent_type) = declare(crate::AggregateKind::Struct, "Enum", 812);
    let image = || {
        owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap()
            .seal()
            .unwrap()
    };
    let binding_image = image();
    let binding = binding_image
        .image_records()
        .selected_nominal_types([parent_type])
        .unwrap();
    let (child, child_type) = declare(crate::AggregateKind::EnumFlags, "Enum::Enum_Flags", 813);
    let nominal_image = image();
    let nominal = nominal_image
        .image_records()
        .selected_nominal_types([child_type])
        .unwrap();
    assert!(matches!(
        binding.clone().merge_selected(&nominal),
        Err(SemanticInputError::DifferentImage)
    ));
    assert_ne!(parent_type, child_type);
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let selected = construction
        .prepare_selected_receipts([&binding, &nominal])
        .unwrap()
        .commit();
    assert_eq!(selected.type_ids().collect::<Vec<_>>(), [
        parent_type,
        child_type
    ]);
    assert_eq!(
        selected
            .nominal_aggregates
            .iter()
            .map(|(id, ..)| *id)
            .collect::<Vec<_>>(),
        [parent, child]
    );
    assert!(selected.aggregates.is_empty());
    assert!(selected.source_members.is_empty());
    construction
        .freeze_selected(&selected)
        .unwrap()
        .authenticates(&selected)
        .unwrap();
    let mut stale = nominal.clone();
    stale.nominal_aggregates[0].1.source_fingerprint += 1;
    assert!(
        matches!(construction.prepare_selected_receipts([&binding, &stale]), Err(SemanticInputError::ChangedAggregateIdentity(id)) if id == child)
    );
}

#[test]
fn data_projection_retains_enum_member_values_without_unrelated_constants() {
    let owner = SemanticStoreOwner::new();
    let underlying = owner.intern_type(Type::Primitive(crate::PrimitiveType::S64));
    crate::test_fixtures::enum_record(&owner, "Choice", underlying, &[
        ("FIRST", 37),
        ("SECOND", 91),
    ]);
    let definition = owner
        .read()
        .aggregates
        .find_named(crate::AggregateKind::Enum, "Choice")
        .unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let unrelated = owner.intern_constant(ConstantValue::Integer(61.into()));
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = image.image_records().selected_values([], []).unwrap();
    let projection = image
        .project_value_data(&owner, &selected, [ty], [])
        .unwrap();
    let records = projection.records();
    let definition = records.aggregate_record(definition).unwrap();
    let members = definition.enum_members().unwrap().members();
    assert_eq!(members.len(), 2);
    for (member, expected) in members.iter().zip([37, 91]) {
        assert_eq!(
            records.constant_record(member.payload.value).as_deref(),
            Some(&ConstantValue::Integer(expected.into()))
        );
    }
    assert!(records.constant_record(unrelated).is_none());
}

#[test]
fn encoding_type_view_keeps_issuer_and_refuses_foreign_records() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let mut view = source.types().clone();
    let scalar = view.find(&Type::Primitive(PrimitiveType::S32)).unwrap();
    let array = construction
        .intern_type_for_view(&mut view, Type::FixedArray {
            element: scalar,
            length: 7,
        })
        .unwrap();
    assert!(Arc::ptr_eq(
        &view.get_shared(array).unwrap(),
        &construction.type_record(array).unwrap()
    ));
    let foreign = SemanticStoreOwner::new();
    let mut foreign_view = foreign.snapshot().types().clone();
    assert!(matches!(
        construction.intern_type_for_view(&mut foreign_view, Type::FixedArray {
            element: scalar,
            length: 8,
        }),
        Err(SemanticInputError::ChangedType(_))
    ));
}

#[test]
fn frozen_construction_shares_helper_tables_and_detaches_only_changes() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(source).unwrap();
    let element = construction.intern_type(Type::Primitive(crate::PrimitiveType::U64));
    let types = (1..=1024)
        .map(|length| construction.intern_type(Type::FixedArray { element, length }))
        .collect::<Vec<_>>();
    let new_shell = |name: &str| {
        let mut draft = owner
            .reserve_aggregate(crate::AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: name.into(),
                source_fingerprint: 18,
            })
            .unwrap();
        let id = draft.id();
        crate::test_support::complete_empty_member_products(draft.definition_mut());
        draft.definition_mut().source_complete = true;
        draft.publish(owner.records().input_receipt()).unwrap();
        owner.records().aggregate_record(id).unwrap()
    };
    // Seed canonical shells into the same table used by nominal admission;
    // semantic-member admission and its rejection paths have separate tests.
    let add_shell = |construction: &SemanticConstruction<'_>, shell: &Arc<AggregateDef>| {
        let SemanticConstructionBacking::Image { nominal_shells, .. } = &construction.backing
        else {
            panic!("expected image construction");
        };
        nominal_shells
            .lock()
            .unwrap()
            .insert_missing(shell.id, shell);
    };
    let shell = new_shell("Prefix");
    add_shell(&construction, &shell);
    let selected = construction
        .record_scope()
        .unwrap()
        .selected_values([types[0]], [])
        .unwrap();
    let prefix = construction.freeze_selected(&selected).unwrap();
    assert_eq!(prefix.helper_types.len(), types.len());
    assert_eq!(prefix.nominal_shells.len(), 1);
    let captures = (0..64)
        .map(|_| construction.freeze_selected(&selected).unwrap())
        .collect::<Vec<_>>();
    for captured in &captures {
        assert!(captured.helper_types.ptr_eq(&prefix.helper_types));
        assert!(captured.nominal_shells.ptr_eq(&prefix.nominal_shells));
    }

    let mut fork = prefix.fork_for_construction(&owner).unwrap();
    // Re-admitting the same canonical record into a fork must keep the same root.
    assert_eq!(
        fork.intern_type(Type::FixedArray { element, length: 1 }),
        types[0]
    );
    add_shell(&fork, &shell);
    let unchanged = fork.freeze_selected(&selected).unwrap();
    assert!(unchanged.helper_types.ptr_eq(&prefix.helper_types));
    assert!(unchanged.nominal_shells.ptr_eq(&prefix.nominal_shells));
    let added = fork.intern_type(Type::FixedArray {
        element,
        length: 1025,
    });
    let added_shell = new_shell("Successor");
    add_shell(&fork, &added_shell);
    let successor = fork.freeze_selected(&selected).unwrap();
    assert_eq!(successor.helper_types.len(), types.len() + 1);
    assert!(std::ptr::eq(
        prefix.helper_types.get(&types[0]).unwrap(),
        successor.helper_types.get(&types[0]).unwrap(),
    ));
    assert!(prefix.image_records().type_record(added).is_none());
    assert!(successor.image_records().type_record(added).is_some());
    assert!(
        prefix
            .image_records()
            .aggregate_identity(added_shell.id)
            .is_none()
    );
    assert!(
        successor
            .image_records()
            .aggregate_identity(added_shell.id)
            .is_some()
    );
    assert!(
        successor
            .image_records()
            .aggregate_record(added_shell.id)
            .is_none()
    );
}

#[test]
fn freeze_selected_retains_admitted_helpers_without_later_construction_writes() {
    let owner = SemanticStoreOwner::new();
    let unselected = owner.intern_constant(ConstantValue::Integer(61.into()));
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let scalar = construction.intern_type(Type::Primitive(PrimitiveType::S32));
    let pointer = construction.intern_type(Type::Pointer {
        pointee: scalar,
        typed: true,
    });
    let value = construction.intern_constant(ConstantValue::Integer(73.into()));
    let selected = construction
        .record_scope()
        .unwrap()
        .selected_values([pointer], [value])
        .unwrap();
    let image = construction.freeze_selected(&selected).unwrap();
    let lowered = construction.intern_constant(ConstantValue::Integer(83.into()));
    let projection = image
        .project_value_data(&owner, &selected, [pointer], [value, lowered])
        .unwrap();
    let later = construction.intern_constant(ConstantValue::Integer(91.into()));
    let records = image.image_records();
    assert!(matches!(records.type_record(pointer).as_deref(),
        Some(Type::Pointer { pointee, typed: true }) if *pointee == scalar));
    assert!(matches!(
        records.type_record(scalar).as_deref(),
        Some(Type::Primitive(PrimitiveType::S32))
    ));
    assert_eq!(
        records.constant_record(value).as_deref(),
        Some(&ConstantValue::Integer(73.into()))
    );
    assert!(records.constant_record(later).is_none());
    let projected = projection.records();
    assert!(records.constant_record(lowered).is_none());
    assert_eq!(
        projected.constant_record(lowered).as_deref(),
        Some(&ConstantValue::Integer(83.into())),
    );
    assert!(Arc::ptr_eq(
        &projected.constant_record(value).unwrap(),
        &records.constant_record(value).unwrap(),
    ));
    assert!(Arc::ptr_eq(
        &projected.type_record(pointer).unwrap(),
        &records.type_record(pointer).unwrap(),
    ));
    assert!(projected.constant_record(unselected).is_none());
    assert!(projected.constant_record(later).is_none());
    let stores = projection.into_stores();
    assert_eq!(stores.owner_id(), owner.owner_id());
    assert!(Arc::ptr_eq(
        &stores.image_records().type_record(pointer).unwrap(),
        &records.type_record(pointer).unwrap(),
    ));
    assert!(stores.constants().get(unselected).is_none());
    assert!(stores.constants().get(later).is_none());
    assert!(source.constants().get(value).is_none());
    assert_eq!(
        construction.records().constant_record(later).as_deref(),
        Some(&ConstantValue::Integer(91.into()))
    );
}

#[test]
fn freezing_selected_pins_does_not_inherit_the_construction_root_pins() {
    let owner = SemanticStoreOwner::new();
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Ambient".into(),
            source_fingerprint: 18,
        })
        .unwrap();
    let id = draft.id();
    crate::test_support::complete_empty_member_products(draft.definition_mut());
    draft.definition_mut().source_complete = true;
    draft.publish(owner.records().input_receipt()).unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let ambient = construction.records().aggregate_record(id).unwrap();
    let selected = construction.record_scope().unwrap().input_receipt();
    let ordinary = construction.fork_for_image().unwrap().seal().unwrap();
    let exact = construction.freeze_selected(&selected).unwrap();
    assert!(Arc::ptr_eq(
        ordinary.aggregate_pins.get(&id).unwrap(),
        &ambient
    ));
    assert!(exact.aggregate_pins.get(&id).is_none());
    assert!(Arc::ptr_eq(
        construction.aggregates.lock().unwrap().get(&id).unwrap(),
        &ambient,
    ));
}

#[test]
fn helper_constant_snapshots_share_until_a_construction_changes() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(source).unwrap();
    let first = construction.intern_constant(ConstantValue::Integer(73.into()));
    let unrelated = (1000..2024)
        .map(|value| construction.intern_constant(ConstantValue::Integer(value.into())))
        .collect::<Vec<_>>();
    let selected = construction
        .record_scope()
        .unwrap()
        .selected_values([], [first])
        .unwrap();
    let before = construction.freeze_selected(&selected).unwrap();
    let unchanged = construction.freeze_selected(&selected).unwrap();
    assert!(before.helper_constants.ptr_eq(&unchanged.helper_constants));
    assert_eq!(
        construction.intern_constant(ConstantValue::Integer(73.into())),
        first
    );
    let repeated = construction.freeze_selected(&selected).unwrap();
    assert!(before.helper_constants.ptr_eq(&repeated.helper_constants));

    let mut fork = before.fork_for_construction(&owner).unwrap();
    let forked = fork.freeze_selected(&selected).unwrap();
    assert!(before.helper_constants.ptr_eq(&forked.helper_constants));
    let later = fork.intern_constant(ConstantValue::Integer(91.into()));
    let changed = fork.freeze_selected(&selected).unwrap();
    assert!(!before.helper_constants.ptr_eq(&changed.helper_constants));
    assert!(before.image_records().constant_record(later).is_none());
    let detached = unrelated
        .iter()
        .filter(|id| {
            !std::ptr::eq(
                before.helper_constants.get(*id).unwrap(),
                changed.helper_constants.get(*id).unwrap(),
            )
        })
        .count();
    assert!(
        detached < unrelated.len() / 4,
        "one new constant must keep unrelated index paths"
    );
    assert_eq!(
        changed.image_records().constant_record(later).as_deref(),
        Some(&ConstantValue::Integer(91.into()))
    );
    assert_eq!(
        before.image_records().constant_record(first).as_deref(),
        Some(&ConstantValue::Integer(73.into()))
    );
}

#[test]
fn retained_layout_distinguishes_ready_pending_and_nominal_only() {
    let owner = SemanticStoreOwner::new();
    let declare = |name: &str| {
        owner.aggregates_mut().declare(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 0,
        })
    };
    let ready = declare("ReadyLayout");
    let pending = declare("PendingLayout");
    let unselected = declare("UnselectedLayout");
    let ty = owner.intern_type(Type::Primitive(crate::PrimitiveType::Bool));
    {
        let mut aggregates = owner.aggregates_mut();
        let record = aggregates.get_mut(ready).unwrap();
        let fields = crate::compiler_owned_field_records(record, [(
            "ready".into(),
            crate::default_field(ty),
            Vec::new(),
        )]);
        record.set_template_fields(fields);
        aggregates
            .get_mut(pending)
            .unwrap()
            .set_body_members_pending();
    }
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(source.clone()).unwrap();
    let mut selected = construction.record_scope().unwrap().input_receipt();
    selected
        .aggregates
        .extend([ready, pending].map(|id| (id, source.aggregates().get(id).unwrap().clone())));
    let image = construction.freeze_selected(&selected).unwrap();
    let records = image.image_records();
    let (record, dependencies) = records
        .retained_layout_dependencies(ready)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(
        &record,
        source.aggregates().get(ready).unwrap()
    ));
    assert_eq!(dependencies, [ty]);
    assert!(matches!(
        records.retained_layout_dependencies(pending),
        Err(crate::MemberProductUnavailable::Pending)
    ));
    assert!(
        records
            .retained_layout_dependencies(unselected)
            .unwrap()
            .is_none()
    );
}

#[test]
fn body_layout_refuses_an_unsealed_source_record_without_pinning_it() {
    let owner = SemanticStoreOwner::new();
    let field_type = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
    let source = crate::AggregateSourceId::new(414, jai_base::TextRange::new(0, 29));
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "UnsealedBodyRecord".into(),
            source_fingerprint: source.fingerprint,
        })
        .unwrap();
    let id = draft.id();
    draft.set_source(source);
    let fields = crate::compiler_owned_field_records(draft.definition_mut(), [(
        "field".into(),
        crate::default_field(field_type),
        Vec::new(),
    )]);
    draft.set_template_fields(fields);
    crate::test_support::complete_empty_member_products(draft.definition_mut());
    draft.publish(owner.records().input_receipt()).unwrap();

    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let body = construction.record_scope().unwrap();
    let before = body.input_receipt();
    assert!(body.body_layout_record(id).is_none());
    assert!(body.input_receipt().same_inputs(&before));

    let ordinary = construction.record_scope().unwrap();
    let nominal = ordinary.aggregate_record(id).unwrap();
    assert!(!nominal.source_complete);
    assert!(nominal.physical_field_records().unwrap().is_some());
    let image = construction
        .freeze_selected(&ordinary.input_receipt())
        .unwrap();
    assert!(image.image_records().aggregate_layout_record(id).is_some());
    assert!(
        image
            .image_records()
            .for_body_layout()
            .aggregate_layout_record(id)
            .is_none()
    );
}

#[test]
fn selected_record_scope_retains_the_frozen_revision_instead_of_the_base_image() {
    let owner = SemanticStoreOwner::new();
    let aggregate = owner.aggregates_mut().declare(crate::AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "SelectedBody".into(),
        source_fingerprint: 19,
    });
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(source.clone()).unwrap();
    let mut chosen = source.aggregates().get(aggregate).unwrap().as_ref().clone();
    chosen.source_body_fingerprint = [73; 32];
    let chosen = Arc::new(chosen);
    let mut selected = construction.record_scope().unwrap().input_receipt();
    selected.aggregates.push((aggregate, chosen.clone()));
    let image = construction.freeze_selected(&selected).unwrap();
    let child = image.fork_for_construction(&owner).unwrap();
    let records = child.selected_record_scope().unwrap();
    assert!(Arc::ptr_eq(
        &records.aggregate_record(aggregate).unwrap(),
        &chosen
    ));
    assert_ne!(
        source
            .aggregates()
            .get(aggregate)
            .unwrap()
            .source_body_fingerprint,
        records
            .aggregate_record(aggregate)
            .unwrap()
            .source_body_fingerprint,
    );

    let root = construction.records().aggregate_record(aggregate).unwrap();
    assert!(!Arc::ptr_eq(&root, &chosen));
    let resumed = construction
        .resume_selected_record_scope(&image, &selected)
        .unwrap();
    for _ in 0..2 {
        assert!(Arc::ptr_eq(
            &resumed.aggregate_record(aggregate).unwrap(),
            &chosen
        ));
    }
    assert!(Arc::ptr_eq(
        &construction.records().aggregate_record(aggregate).unwrap(),
        &root
    ));

    let mut replacement = selected;
    replacement.aggregates[0].1 = Arc::new(chosen.as_ref().clone());
    assert!(matches!(
        construction.resume_selected_record_scope(&image, &replacement),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
}

#[test]
fn prepared_value_admission_freezes_its_exact_inputs_before_commit() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let u64_type = owner
        .types_mut()
        .intern(Type::Primitive(PrimitiveType::U64));
    let ty = owner.types_mut().intern(Type::Pointer {
        pointee: u64_type,
        typed: true,
    });
    let constant = owner
        .constants_mut()
        .intern(ConstantValue::Integer(119.into()));
    let selected = owner.records().selected_values([ty], [constant]).unwrap();
    let prepared = construction.prepare_selected_values(&selected).unwrap();
    let admitted_receipt = prepared.receipt().clone();
    let image = prepared.freeze_selected(&admitted_receipt).unwrap();

    drop(prepared);
    let projection = image
        .project_value_data(&owner, &admitted_receipt, [ty], [constant])
        .unwrap();

    assert!(
        construction
            .record_scope()
            .unwrap()
            .type_record(ty)
            .is_none(),
        "preparing a frozen image does not commit selected helpers"
    );
    assert_eq!(
        image.image_records().type_record(ty).as_deref(),
        Some(&Type::Pointer {
            pointee: u64_type,
            typed: true,
        })
    );
    assert_eq!(
        image.image_records().constant_record(constant).as_deref(),
        Some(&ConstantValue::Integer(119.into()))
    );

    construction.admit_selected_values(&selected).unwrap();
    assert_eq!(
        construction
            .record_scope()
            .unwrap()
            .type_record(ty)
            .as_deref(),
        Some(&Type::Pointer {
            pointee: u64_type,
            typed: true,
        })
    );
    assert_eq!(image.image_records().owner_id(), owner.owner_id());
    assert!(Arc::ptr_eq(
        &projection.records().constant_record(constant).unwrap(),
        &image.image_records().constant_record(constant).unwrap(),
    ));
    assert!(source.types().get(ty).is_none());
}

#[test]
fn freeze_selected_lays_out_helper_types_from_the_frozen_image() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let element = construction.intern_type(Type::Primitive(PrimitiveType::U16));
    let array = construction.intern_type(Type::FixedArray { element, length: 7 });
    let selected = construction
        .record_scope()
        .unwrap()
        .selected_values([array], [])
        .unwrap();
    let image = construction.freeze_selected(&selected).unwrap();
    let mut layouts = crate::LayoutStore::new();
    let layout = layouts
        .layout_of_image(
            &image.image_records(),
            array,
            &crate::TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!(layout.size, 14);
    assert_eq!(layout.align, 2);
    assert!(source.types().get(array).is_none());
}

#[test]
fn freeze_selected_refuses_a_receipt_from_an_independent_image_owner() {
    let owner = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let other = SemanticStoreOwner::new();
    let other_input = other
        .construction_for_image(Arc::new(other.snapshot()))
        .unwrap();
    assert_eq!(
        construction
            .freeze_selected(&other_input.records().input_receipt())
            .err(),
        Some(SemanticInputError::DifferentOwner)
    );
    let image = construction.seal().unwrap();
    assert_eq!(
        image
            .project_value_data(&owner, &other_input.records().input_receipt(), [], [])
            .err(),
        Some(SemanticInputError::DifferentOwner)
    );
}

#[test]
fn freeze_selected_refuses_a_different_image_of_the_same_owner() {
    let owner = SemanticStoreOwner::new();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    owner
        .construction()
        .intern_constant(ConstantValue::Integer(47.into()));
    let later = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    assert_eq!(
        construction
            .freeze_selected(&later.records().input_receipt())
            .err(),
        Some(SemanticInputError::DifferentImage)
    );
    let image = construction.seal().unwrap();
    assert_eq!(
        image
            .project_value_data(&owner, &later.records().input_receipt(), [], [])
            .err(),
        Some(SemanticInputError::DifferentImage)
    );
}

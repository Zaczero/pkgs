//! Projection keeps nominal checking proof separate from demanded body data.

use jai_base::TextRange;

use super::*;
use crate::test_support::complete_empty_member_products;
use crate::{AggregateKind, AggregateSourceId, PrimitiveType};

fn source_draft(
    owner: &SemanticStoreOwner,
    name: &str,
    fingerprint: u64,
) -> (Box<AggregateWriteDraft>, TypeId) {
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    draft.set_source(AggregateSourceId::new(fingerprint, TextRange::new(0, 80)));
    let ty = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: Vec::new(),
    });
    (Box::new(draft), ty)
}

fn install_field(draft: &mut AggregateWriteDraft, ty: TypeId) {
    complete_empty_member_products(draft.definition_mut());
    crate::append_test_field(
        draft.definition_mut(),
        ("value".into(), crate::default_field(ty), Vec::new()),
    );
}

fn publish(
    owner: &SemanticStoreOwner,
    mut prepared: PreparedSourceMemberPublication,
) -> (SourceMemberPublication, Box<AggregateWriteDraft>) {
    let applied = owner
        .admit_source_publication(&mut prepared)
        .unwrap()
        .apply();
    let publication = applied.publication();
    applied.release();
    (publication, prepared.into_draft())
}

fn project_constant(
    owner: SemanticStoreOwner,
    constant: ConstId,
) -> (SemanticDataProjection, SemanticInputReceipt) {
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(source).unwrap();
    let selected = owner.records().selected_values([], [constant]).unwrap();
    let selected = construction.admit_selected_values(&selected).unwrap();
    let image = construction.freeze_selected(&selected).unwrap();
    let projection = image
        .project_value_data(&owner, &selected, [], [constant])
        .unwrap();
    (projection, selected)
}

fn callable_source() -> crate::ExecutableSourceIdentity {
    crate::ExecutableSourceIdentity {
        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: jai_base::UnitId(17),
            instance: jai_base::UnitInstanceFingerprint([0x31; 32]),
        }),
        revision: jai_base::SourceRevision(4),
    }
}

fn declaration_callable() -> crate::ExecutableCallableIdentity {
    crate::ExecutableCallableIdentity {
        origin: crate::ExecutableCallableOrigin::Declaration {
            provider: crate::ExecutableProviderDeclaration {
                source: callable_source(),
                declaration_slot: 3,
                declaration_fingerprint: [0x42; 32],
            },
            body_slot: 5,
            body_fingerprint: [0x53; 32],
        },
        specialization: None,
    }
}

#[test]
fn constant_projection_retains_storage_source_types_and_their_underlying_byte() {
    for nested in [false, true] {
        let owner = SemanticStoreOwner::new();
        let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
        let nominal_identity = crate::NominalDefinitionIdentity::fresh_private();
        let source_type = owner.intern_type(Type::Distinct {
            name: "Storage_Byte".into(),
            nominal_identity,
            underlying: byte,
            variant_flags: Type::DISTINCT_VARIANT,
        });
        let destination_type = owner.intern_type(Type::Primitive(PrimitiveType::F32));
        let child = owner.intern_constant(ConstantValue::Integer(127.into()));
        let target = crate::TargetSpec::of(crate::Target::LinuxX64);
        let mut layouts = crate::LayoutStore::new();
        let destination_layout = layouts
            .layout_of_records(&owner.records(), destination_type, &target)
            .unwrap();
        let source_layout = layouts
            .layout_of_records(&owner.records(), source_type, &target)
            .unwrap();
        let mut storage =
            crate::ConstantStorageBuilder::from_layout(layouts.get(destination_layout).unwrap())
                .unwrap();
        storage
            .write_slice(0, child, layouts.get(source_layout).unwrap(), 0, 1)
            .unwrap();
        let stored = owner.intern_constant(storage.finish());
        let root = if nested {
            owner.intern_constant(ConstantValue::Any {
                witness: destination_type,
                payload: stored,
            })
        } else {
            stored
        };
        let (projection, selected) = project_constant(owner, root);

        // The issuing owner and construction are gone; only selected pins remain.
        let records = projection.records();
        records.authenticates(&selected).unwrap();
        assert_eq!(
            records.type_record(source_type).as_deref(),
            Some(&Type::Distinct {
                name: "Storage_Byte".into(),
                nominal_identity,
                underlying: byte,
                variant_flags: Type::DISTINCT_VARIANT,
            })
        );
        assert_eq!(
            records.type_record(byte).as_deref(),
            Some(&Type::Primitive(PrimitiveType::U8))
        );
        assert_eq!(
            records.constant_record(child).as_deref(),
            Some(&ConstantValue::Integer(127.into()))
        );
        assert!(records.constant_record(stored).is_some());
        assert!(records.type_record(destination_type).is_some());
    }
}

#[test]
fn constant_projection_retains_an_erased_procedure_addresses_callable_signature() {
    let owner = SemanticStoreOwner::new();
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let address = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let result = owner.intern_type(Type::Primitive(PrimitiveType::F64));
    let signature = owner.intern_type(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![result],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention: crate::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let root = owner.intern_constant(ConstantValue::ProcedureAddress {
        symbol: "erased_procedure".into(),
        ty: address,
        callable: declaration_callable(),
        callable_signature: Some(signature),
    });
    let (projection, selected) = project_constant(owner, root);
    let records = projection.records();
    records.authenticates(&selected).unwrap();
    assert!(records.type_record(signature).is_some());
    assert_eq!(
        records.type_record(result).as_deref(),
        Some(&Type::Primitive(PrimitiveType::F64))
    );
}

#[test]
fn constant_projection_retains_a_generated_initializer_identitys_target() {
    let owner = SemanticStoreOwner::new();
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let address = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let target = owner.intern_type(Type::FixedArray {
        element: byte,
        length: 19,
    });
    let root = owner.intern_constant(ConstantValue::ProcedureAddress {
        symbol: "erased_initializer".into(),
        ty: address,
        callable: crate::ExecutableCallableIdentity {
            origin: crate::ExecutableCallableOrigin::GeneratedInitializer {
                source: crate::InitializerSource::Authored(callable_source()),
                target,
                target_fingerprint: crate::SemanticFingerprint([0x64; 32]),
                initializer_fingerprint: crate::SemanticFingerprint([0x65; 32]),
            },
            specialization: None,
        },
        callable_signature: None,
    });
    let (projection, selected) = project_constant(owner, root);
    let records = projection.records();
    records.authenticates(&selected).unwrap();
    assert_eq!(
        records.type_record(target).as_deref(),
        Some(&Type::FixedArray {
            element: byte,
            length: 19,
        })
    );
    assert!(records.type_record(byte).is_some());
}

#[test]
fn constant_projection_retains_callable_substitution_types_and_constant_payloads() {
    let owner = SemanticStoreOwner::new();
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let address = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let bound_type = owner.intern_type(Type::Primitive(PrimitiveType::S16));
    let bound_value_type = owner.intern_type(Type::Distinct {
        name: "Bound_Byte".into(),
        nominal_identity: crate::NominalDefinitionIdentity::fresh_private(),
        underlying: byte,
        variant_flags: Type::DISTINCT_VARIANT,
    });
    let payload = owner.intern_constant(ConstantValue::Integer(61.into()));
    let identity = Arc::new(crate::NormalizedValueKey {
        domain: crate::ValueKeyDomain {
            universe: owner.universe_id(),
            target: crate::TargetSpec::of(crate::Target::LinuxX64),
        },
        ty: bound_value_type,
        storage: crate::StorageValueKey::new([crate::StorageKeyRun::Bytes(vec![61])], &[]).unwrap(),
    });
    let mut callable = declaration_callable();
    callable.specialization = Some(crate::ExecutableCallableSpecialization {
        body_bindings: None,
        body_version: None,
        substitution: crate::Substitution::new(vec![
            crate::SubstitutionEntry {
                key: crate::SubstitutionKey::Generic(crate::GenericParameterId([0x75; 32])),
                value: crate::SubstitutionValue::Type(bound_type),
            },
            crate::SubstitutionEntry {
                key: crate::SubstitutionKey::Baked {
                    owner: crate::SemanticFingerprint([0x86; 32]),
                    ordinal: 0,
                },
                value: crate::SubstitutionValue::Value(
                    crate::NormalizedSubstitutionValue::from_normalized_input(
                        identity,
                        crate::SubstitutionRepresentation::Constant(payload),
                    ),
                ),
            },
        ])
        .unwrap(),
        specialization: Vec::new(),
    });
    let value = ConstantValue::ProcedureAddress {
        symbol: "specialized_address".into(),
        ty: address,
        callable,
        callable_signature: None,
    };
    // Baked arguments belong to semantic identity, not the stored address payload.
    assert_eq!(value.child_constants().count(), 0);
    let root = owner.intern_constant(value);
    let (projection, selected) = project_constant(owner, root);
    let records = projection.records();
    records.authenticates(&selected).unwrap();
    assert!(records.type_record(bound_type).is_some());
    assert!(records.type_record(bound_value_type).is_some());
    assert!(records.type_record(byte).is_some());
    assert_eq!(
        records.constant_record(payload).as_deref(),
        Some(&ConstantValue::Integer(61.into()))
    );
}

#[test]
fn constant_projection_retains_callable_slot_specialization_types() {
    let owner = SemanticStoreOwner::new();
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let address = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let bound_type = owner.intern_type(Type::Primitive(PrimitiveType::F64));
    let bound_value_type = owner.intern_type(Type::Primitive(PrimitiveType::U16));
    let mut callable = declaration_callable();
    callable.specialization = Some(crate::ExecutableCallableSpecialization {
        body_bindings: None,
        body_version: None,
        substitution: crate::Substitution::default(),
        specialization: vec![
            crate::ProcedureSpecialization {
                slot: crate::ProcedureSpecializationSlot::Generic(0),
                value: crate::ProcedureSpecializationValue::Type(bound_type),
            },
            crate::ProcedureSpecialization {
                slot: crate::ProcedureSpecializationSlot::Baked(0),
                value: crate::ProcedureSpecializationValue::Value(Arc::new(
                    crate::NormalizedValueKey {
                        domain: crate::ValueKeyDomain {
                            universe: owner.universe_id(),
                            target: crate::TargetSpec::of(crate::Target::LinuxX64),
                        },
                        ty: bound_value_type,
                        storage: crate::StorageValueKey::new(
                            [crate::StorageKeyRun::Bytes(vec![29, 1])],
                            &[],
                        )
                        .unwrap(),
                    },
                )),
            },
        ],
    });
    let root = owner.intern_constant(ConstantValue::ProcedureAddress {
        symbol: "slot_specialized_address".into(),
        ty: address,
        callable,
        callable_signature: None,
    });
    let (projection, selected) = project_constant(owner, root);
    let records = projection.records();
    records.authenticates(&selected).unwrap();
    assert!(records.type_record(bound_type).is_some());
    assert!(records.type_record(bound_value_type).is_some());
}

#[test]
fn nominal_proof_retains_values_without_demanding_its_unselected_child() {
    let (projection, selected, parent, child, parent_type, child_type, constant, identity) = {
        let owner = SemanticStoreOwner::new();
        let source = Arc::new(owner.snapshot());
        let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
        let constant = owner.intern_constant(ConstantValue::Integer(73.into()));
        let (mut parent_draft, parent_type) = source_draft(&owner, "Parent", 64970);
        let parent = parent_draft.id();
        let identity = (
            parent_draft.definition().key.clone(),
            parent_draft.definition().source,
        );
        let (child_draft, child_type) = source_draft(&owner, "Parent::Child", 64971);
        let child = child_draft.id();
        child_draft
            .publish(owner.records().input_receipt())
            .unwrap();
        install_field(&mut parent_draft, child_type);
        parent_draft
            .publish(owner.records().input_receipt())
            .unwrap();
        let live = owner
            .records()
            .selected_values([parent_type], [constant])
            .unwrap();
        let selected = construction.admit_selected_values(&live).unwrap();
        let image = construction.freeze_selected(&selected).unwrap();
        assert!(std::ptr::eq(image.source_image(), source.as_ref()));
        assert!(source.aggregates().get(parent).is_none());
        assert!(source.aggregates().get(child).is_none());
        assert!(selected.aggregates.is_empty());
        assert_eq!(selected.nominal_aggregates.len(), 1);
        let projection = image.project_value_data(&owner, &selected, [], []).unwrap();
        assert!(matches!(
            image.project_value_data(&owner, &selected, [child_type], []),
            Err(SemanticInputError::MissingAggregate(id)) if id == child
        ));
        (
            projection,
            selected,
            parent,
            child,
            parent_type,
            child_type,
            constant,
            identity,
        )
    };

    // Neither the issuing store nor the construction remains alive.
    let records = projection.records();
    assert!(projection.receipt().same_inputs(&selected));
    records.authenticates(&selected).unwrap();
    records.authenticates(projection.receipt()).unwrap();
    assert!(records.type_record(parent_type).is_some());
    assert!(records.type_record(child_type).is_none());
    assert!(records.aggregate_record(parent).is_none());
    assert!(records.aggregate_record(child).is_none());
    assert_eq!(records.aggregate_identity(parent), Some(identity.clone()));
    assert_eq!(
        crate::MemberPathRecords::aggregate_identity(&records, parent),
        Some(identity)
    );
    assert_eq!(
        records.constant_record(constant).as_deref(),
        Some(&ConstantValue::Integer(73.into()))
    );

    let foreign = SemanticStoreOwner::new();
    assert_eq!(
        records.authenticates(&foreign.records().input_receipt()),
        Err(SemanticInputError::DifferentOwner)
    );
    let mut unissued = selected.clone();
    let (id, record) = &mut unissued.types[0];
    let changed = *id;
    *record = Arc::new(record.as_ref().clone());
    assert_eq!(
        records.authenticates(&unissued),
        Err(SemanticInputError::ChangedType(changed))
    );
    let mut changed = selected.clone();
    changed.nominal_aggregates[0]
        .1
        .qualified_name
        .push_str("_other");
    assert_eq!(
        records.authenticates(&changed),
        Err(SemanticInputError::ChangedAggregateIdentity(parent))
    );
}

#[test]
fn header_proof_retains_pending_members_without_granting_value_data() {
    for kind in [
        AggregateKind::Struct,
        AggregateKind::Enum,
        AggregateKind::EnumFlags,
    ] {
        let owner = SemanticStoreOwner::new();
        let mut draft = owner
            .reserve_aggregate(AggregateKey {
                kind,
                qualified_name: "Pending_Header".into(),
                source_fingerprint: 64973,
            })
            .unwrap();
        let aggregate = draft.id();
        draft.set_source(AggregateSourceId::new(64973, TextRange::new(0, 80)));
        if matches!(kind, AggregateKind::Enum | AggregateKind::EnumFlags) {
            draft.definition_mut().underlying =
                Some(owner.intern_type(Type::Primitive(PrimitiveType::U8)));
        }
        let ty = owner.intern_type(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        draft.publish(owner.records().input_receipt()).unwrap();
        let construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let records = construction.record_scope().unwrap();
        let header = records.aggregate_record(aggregate).unwrap();
        assert!(!header.source_complete);
        let selected = records.input_receipt();
        let image = construction.freeze_selected(&selected).unwrap();
        let projection = image.project_value_data(&owner, &selected, [], []).unwrap();
        assert!(projection.receipt().same_inputs(&selected));
        assert!(projection.records().aggregate_record(aggregate).is_none());
        projection.records().authenticates(&selected).unwrap();
        assert!(
            matches!(
                image.project_value_data(&owner, &selected, [ty], []),
                Err(SemanticInputError::MemberProductUnavailable {
                    aggregate: id,
                    error: crate::MemberProductUnavailable::Pending,
                }) if id == aggregate
            ),
            "{kind:?}: a header does not provide its pending value product"
        );
    }
}

#[test]
fn executable_projection_keeps_foreign_image_aggregate_pins() {
    let owner = SemanticStoreOwner::new();
    let receiver_source = Arc::new(owner.snapshot());
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (mut draft, ty) = source_draft(&owner, "Argument", 64973);
    let aggregate = draft.id();
    install_field(&mut draft, number);
    draft.publish(owner.records().input_receipt()).unwrap();

    let issuer = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let roots = issuer.image_records().selected_values([ty], []).unwrap();
    let argument = issuer.project_value_data(&owner, &roots, [ty], []).unwrap();
    assert!(receiver_source.aggregates().get(aggregate).is_none());
    let receiver = owner.construction_for_image(receiver_source).unwrap();
    let selected = receiver.admit_selected_values(argument.receipt()).unwrap();
    let body = receiver.freeze_selected(&selected).unwrap();
    let result = body
        .project_execution_data(&owner, &selected, [ty], [], &[])
        .unwrap();
    assert!(Arc::ptr_eq(
        &result.records().aggregate_record(aggregate).unwrap(),
        &argument.records().aggregate_record(aggregate).unwrap()
    ));

    let mut conflicting = argument.receipt().clone();
    let (_, record) = conflicting
        .aggregates
        .iter_mut()
        .find(|(id, _)| *id == aggregate)
        .unwrap();
    *record = Arc::new(record.as_ref().clone());
    assert!(matches!(
        receiver.admit_selected_values(&conflicting),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    let foreign = SemanticStoreOwner::new();
    assert!(matches!(
        receiver.admit_selected_values(&foreign.records().input_receipt()),
        Err(SemanticInputError::DifferentOwner)
    ));
}

#[test]
fn template_only_reach_retains_identity_but_concrete_reach_requires_members() {
    let owner = SemanticStoreOwner::new();
    let (template_draft, template_type) = source_draft(&owner, "Conditional", 64980);
    let template = template_draft.id();
    template_draft
        .publish(owner.records().input_receipt())
        .unwrap();

    let (mut instance_draft, instance_type) = source_draft(&owner, "Conditional(s32)", 64981);
    let instance = instance_draft.id();
    instance_draft.definition_mut().template = Some(template);
    complete_empty_member_products(instance_draft.definition_mut());
    instance_draft.source_complete = true;
    instance_draft
        .publish(owner.records().input_receipt())
        .unwrap();

    let (mut bridge_draft, bridge_type) = source_draft(&owner, "Bridge", 64982);
    install_field(&mut bridge_draft, template_type);
    bridge_draft.source_complete = true;
    bridge_draft
        .publish(owner.records().input_receipt())
        .unwrap();

    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = image.image_records().selected_values([], []).unwrap();
    let projection = image
        .project_value_data(&owner, &selected, [instance_type], [])
        .unwrap();
    assert_eq!(
        projection.concrete_aggregate_ids().collect::<Vec<_>>(),
        vec![instance]
    );
    let records = projection.records();
    assert_eq!(
        records.aggregate_record(instance).unwrap().template,
        Some(template)
    );
    assert_eq!(
        records
            .aggregate_record(template)
            .unwrap()
            .key
            .qualified_name,
        "Conditional"
    );
    assert!(matches!(
        image.project_value_data(&owner, &selected, [template_type], []),
        Err(SemanticInputError::MemberProductUnavailable {
            aggregate,
            error: crate::MemberProductUnavailable::Pending,
        }) if aggregate == template
    ));
    assert!(matches!(
        image.project_value_data(&owner, &selected, [instance_type, template_type], []),
        Err(SemanticInputError::MemberProductUnavailable {
            aggregate,
            error: crate::MemberProductUnavailable::Pending,
        }) if aggregate == template
    ));
    assert!(matches!(
        image.project_value_data(&owner, &selected, [instance_type, bridge_type], []),
        Err(SemanticInputError::MemberProductUnavailable {
            aggregate,
            error: crate::MemberProductUnavailable::Pending,
        }) if aggregate == template
    ));
}

#[test]
fn nominal_projection_retains_issued_instance_and_template_classification() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(source).unwrap();
    let reservation = super::super::tests::reserve_nominal_fixture(&owner, "Projected_Instance");
    construction.admit_nominal(&reservation.receipt()).unwrap();
    let instance = reservation.id();
    let template = reservation.receipt().template().id;
    let instance_type = construction.intern_type(Type::Aggregate {
        definition: instance,
        arguments: Vec::new(),
    });
    let template_type = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: Vec::new(),
    });
    let issued = owner
        .records()
        .selected_values([template_type], [])
        .unwrap();
    construction.admit_selected_values(&issued).unwrap();
    let records = construction.record_scope().unwrap();
    let selected = records
        .selected_values([instance_type, template_type], [])
        .unwrap();
    let image = construction.freeze_selected(&selected).unwrap();
    let data = image.project_value_data(&owner, &selected, [], []).unwrap();
    let projected = data.records();
    projected.authenticates(&selected).unwrap();
    let instance_record = projected.nominal_aggregate_record(instance).unwrap();
    assert!(Arc::ptr_eq(&instance_record, reservation.shell()));
    assert!(instance_record.parameters.is_empty());
    assert!(matches!(
        instance_record.instance_state(),
        Some(crate::AggregateInstanceState::Constructing(_))
    ));
    assert_eq!(
        projected
            .nominal_aggregate_record(template)
            .unwrap()
            .parameters
            .len(),
        1
    );
    assert!(projected.aggregate_record(instance).is_none());
    assert!(projected.aggregate_record(template).is_none());
}

#[test]
fn demanded_any_retains_only_its_admitted_canonical_abi_representation() {
    let owner = SemanticStoreOwner::new();
    let any = owner.intern_type(Type::Primitive(PrimitiveType::Any));
    let (mut lookalike, _) = source_draft(&owner, "Any_Struct", 64973);
    complete_empty_member_products(lookalike.definition_mut());
    lookalike.source_complete = true;
    lookalike.publish(owner.records().input_receipt()).unwrap();
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = image.image_records().selected_values([], []).unwrap();
    assert!(matches!(
        image.project_execution_data(&owner, &selected, [any], [], &[]),
        Err(crate::ExecutionProjectionError::PendingRepresentation(
            PrimitiveType::Any
        ))
    ));

    let (mut draft, representation) = source_draft(&owner, "Admitted_Any", 64974);
    let canonical = draft.id();
    let pointer = owner.intern_type(Type::Pointer {
        pointee: owner.intern_type(Type::Primitive(PrimitiveType::Void)),
        typed: true,
    });
    complete_empty_member_products(draft.definition_mut());
    for name in ["type", "value_pointer"] {
        crate::append_test_field(
            draft.definition_mut(),
            (name.into(), crate::default_field(pointer), Vec::new()),
        );
    }
    draft.source_complete = false;
    draft.publish(owner.records().input_receipt()).unwrap();
    let selected = owner.records().input_receipt();
    let mut draft = owner.edit_source_members(canonical, &selected).unwrap();
    draft.source_complete = true;
    let prepared = owner
        .prepare_closed_source_members(draft, &selected)
        .unwrap_or_else(|refusal| panic!("representation publication: {:?}", refusal.reason));
    let (SourceMemberPublication::ClosedMembers(publication), _) = publish(&owner, prepared) else {
        panic!("completed representation");
    };
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = image.image_records().selected_values([], []).unwrap();
    let grant = image
        .issue_published_execution_representation(
            &owner,
            crate::ExecutionRecordKind::Primitive(PrimitiveType::Any),
            representation,
            &publication,
        )
        .unwrap();
    let empty = image.project_value_data(&owner, &selected, [], []).unwrap();
    let empty = owner
        .construction_for_image(Arc::new(empty.into_stores()))
        .unwrap();
    let empty = empty.seal().unwrap();
    for consumer in [&image, &empty] {
        let selected = consumer.image_records().selected_values([], []).unwrap();
        let data = consumer
            .project_execution_data(&owner, &selected, [any], [], std::slice::from_ref(&grant))
            .unwrap();
        assert!(data.records().type_record(representation).is_some());
        assert!(Arc::ptr_eq(
            &data.records().aggregate_record(canonical).unwrap(),
            &image.image_records().aggregate_record(canonical).unwrap()
        ));
    }
}

#[test]
fn descriptive_reflection_exports_a_nominal_instead_of_a_layout_pin() {
    let owner = SemanticStoreOwner::new();
    let (draft, ty) = source_draft(&owner, "Described", 64973);
    let aggregate = draft.id();
    draft.publish(owner.records().input_receipt()).unwrap();
    let construction = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap();
    let descriptor = construction
        .reflection_type_receipt(ty, [], [], BTreeSet::new(), BTreeSet::new())
        .unwrap();
    let reflected = SemanticDataProjection::from_reflection_records([&descriptor], [], []).unwrap();
    let descriptive = reflected
        .reflection_executable_receipt([(&descriptor, false)])
        .unwrap();
    assert!(descriptive.aggregates.is_empty());
    assert_eq!(descriptive.nominal_aggregates[0].0, aggregate);
    let concrete = reflected
        .reflection_executable_receipt([(&descriptor, true)])
        .unwrap();
    assert_eq!(concrete.aggregates[0].0, aggregate);
}

#[test]
fn demanded_content_requires_its_original_product_and_retains_auxiliary_inputs() {
    let owner = SemanticStoreOwner::new();
    let number = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let (child_draft, child_type) = source_draft(&owner, "Demanded::Child", 64979);
    let child = child_draft.id();
    child_draft
        .publish(owner.records().input_receipt())
        .unwrap();
    let (draft, ty) = source_draft(&owner, "Demanded", 64972);
    let aggregate = draft.id();
    draft.publish(owner.records().input_receipt()).unwrap();
    let source = Arc::new(owner.snapshot());
    let construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let records = construction.record_scope().unwrap();
    let selected = records.input_receipt();
    let before = construction.freeze_selected(&selected).unwrap();
    assert!(matches!(
        before.project_value_data(&owner, &selected, [ty], []),
        Err(SemanticInputError::MemberProductUnavailable {
            aggregate: id,
            error: crate::MemberProductUnavailable::Pending,
        }) if id == aggregate
    ));
    let Some(SourceNamespaceRead::Pending(pending)) =
        records.source_namespace_read(aggregate).unwrap()
    else {
        panic!("the original source namespace is pending");
    };
    let mut draft = owner
        .edit_source_members(aggregate, &owner.records().input_receipt())
        .unwrap();
    install_field(&mut draft, number);
    let mut associated = crate::MemberProductBuilder::new();
    associated
        .push(crate::AggregateMemberRecord::compiler_owned(
            crate::AggregateMemberId {
                source: draft.source.unwrap(),
                range: TextRange::new(1, 8),
                ordinal: 0,
            },
            "Child".into(),
            crate::AggregateDeclaration {
                ty: crate::AggregateDeclarationType::Final(child_type),
                value: crate::AggregateDeclarationValue::NonConstant,
            },
        ))
        .unwrap();
    draft
        .definition_mut()
        .set_associated_declarations(associated.finish());
    let prepared = owner
        .prepare_source_namespace(draft, &owner.records().input_receipt())
        .unwrap_or_else(|refusal| panic!("namespace: {:?}", refusal.reason));
    let names = prepared.selected_member_namespace(ty).unwrap();
    let (SourceMemberPublication::Namespace(namespace), mut draft) = publish(&owner, prepared)
    else {
        panic!("original namespace publication");
    };
    assert!(Arc::ptr_eq(names.definition(), namespace.definition()));
    assert!(
        names
            .definition()
            .associated_declaration("Child")
            .unwrap()
            .is_some()
    );
    construction
        .prepare_source_namespace(&records, &pending, &namespace)
        .unwrap()
        .commit();
    let Some(SourceContentRead::Pending(pending)) = records.source_content_read(aggregate).unwrap()
    else {
        panic!("the namespace does not complete the source content");
    };
    let auxiliary_type = owner.intern_type(Type::FixedArray {
        element: number,
        length: 13,
    });
    let auxiliary_constant = owner.intern_constant(ConstantValue::Integer(91.into()));
    let original_inputs = owner
        .records()
        .selected_values([auxiliary_type], [auxiliary_constant])
        .unwrap();
    draft.source_complete = true;
    let prepared = owner
        .prepare_source_members(draft, &namespace, &original_inputs, &[])
        .unwrap_or_else(|refusal| panic!("content: {:?}", refusal.reason));
    let (SourceMemberPublication::Members(content), _) = publish(&owner, prepared) else {
        panic!("original content publication");
    };
    construction
        .prepare_source_content(&records, &pending, &content)
        .unwrap()
        .commit();
    let reflection = construction
        .fork_for_reflection(&records, &[aggregate].into_iter().collect())
        .unwrap()
        .reflection_type_receipt(ty, [], [], BTreeSet::new(), BTreeSet::new())
        .unwrap();
    let reflected = SemanticDataProjection::from_reflection_records([&reflection], [], []).unwrap();
    assert!(matches!(
        before.extend_selected(&owner, &selected, [], [reflected.receipt()]),
        Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
    ));
    let receipt = reflected
        .reflection_executable_receipt([(&reflection, true)])
        .unwrap();
    let (joined, _) = before
        .extend_selected(&owner, &selected, [], [&receipt])
        .unwrap();
    assert!(Arc::ptr_eq(
        &joined.image_records().aggregate_record(aggregate).unwrap(),
        content.definition(),
    ));
    let selected = records.input_receipt();
    let image = construction.freeze_selected(&selected).unwrap();
    for roots in [Vec::new(), vec![ty]] {
        // Explicit data demand and a selected full Content product both retain
        // the body, even when no expression refers to the auxiliary values.
        let data = image
            .project_value_data(&owner, &selected, roots, [])
            .unwrap();
        let records = data.records();
        records.authenticates(&selected).unwrap();
        records.authenticates(data.receipt()).unwrap();
        assert!(Arc::ptr_eq(
            &records.aggregate_record(aggregate).unwrap(),
            content.definition()
        ));
        assert!(records.type_record(child_type).is_some());
        assert!(Arc::ptr_eq(
            &records.nominal_aggregate_record(child).unwrap(),
            &image
                .image_records()
                .nominal_aggregate_record(child)
                .unwrap()
        ));
        assert!(records.aggregate_record(child).is_none());
        assert_eq!(data.concrete_aggregate_ids().collect::<Vec<_>>(), [
            aggregate
        ]);
        let replay = image
            .project_value_data(&owner, data.receipt(), [], [])
            .unwrap();
        assert_eq!(replay.concrete_aggregate_ids().collect::<Vec<_>>(), [
            aggregate
        ]);
        assert!(matches!(
            image.project_value_data(&owner, &selected, [child_type], []),
            Err(SemanticInputError::MemberProductUnavailable {
                aggregate: id,
                error: crate::MemberProductUnavailable::Pending,
            }) if id == child
        ));
        assert_eq!(
            records.constant_record(auxiliary_constant).as_deref(),
            Some(&ConstantValue::Integer(91.into()))
        );
        assert_eq!(
            records.type_record(auxiliary_type).as_deref(),
            Some(&Type::FixedArray {
                element: number,
                length: 13,
            })
        );
        let mut unissued = selected.clone();
        unissued
            .aggregates
            .push((aggregate, Arc::new(content.definition().as_ref().clone())));
        assert_eq!(
            records.authenticates(&unissued),
            Err(SemanticInputError::ChangedAggregate(aggregate))
        );
        assert!(matches!(
            image.project_value_data(&owner, &unissued, [ty], []),
            Err(SemanticInputError::ChangedAggregate(id)) if id == aggregate
        ));
    }

    for receiver_source in [Arc::clone(&source), Arc::new(owner.snapshot())] {
        let receiver = owner
            .construction_for_image(Arc::clone(&receiver_source))
            .unwrap();
        let admitted = receiver.admit_selected_values(&selected).unwrap();
        let frozen = receiver.freeze_selected(&admitted).unwrap();
        assert!(std::ptr::eq(
            frozen.source_image(),
            receiver_source.as_ref()
        ));
        let data = frozen
            .project_value_data(&owner, &admitted, [ty], [])
            .unwrap();
        data.records().authenticates(&admitted).unwrap();
        assert!(Arc::ptr_eq(
            &data.records().aggregate_record(aggregate).unwrap(),
            content.definition()
        ));
        let executable = frozen
            .project_execution_data(&owner, &admitted, [ty], [], &[])
            .unwrap();
        assert!(Arc::ptr_eq(
            &executable.records().aggregate_record(aggregate).unwrap(),
            content.definition()
        ));
        if receiver_source.revision() != source.revision() {
            assert_eq!(
                data.records().authenticates(&selected),
                Err(SemanticInputError::DifferentImage)
            );
        }
    }

    let retained = image
        .project_value_data(&owner, &selected, [ty], [])
        .unwrap();
    let source_lifetime = Arc::downgrade(&source);
    drop(records);
    drop(image);
    drop(construction);
    drop(content);
    drop(selected);
    drop(source);
    drop(owner);
    assert!(
        source_lifetime.upgrade().is_some(),
        "the projection owns the original namespace's image binding"
    );
    retained
        .records()
        .authenticates(retained.receipt())
        .unwrap();
    assert_eq!(
        retained
            .records()
            .constant_record(auxiliary_constant)
            .as_deref(),
        Some(&ConstantValue::Integer(91.into()))
    );
}

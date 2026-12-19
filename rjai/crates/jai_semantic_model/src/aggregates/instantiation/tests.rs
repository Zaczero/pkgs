use super::*;

fn source_image(
    owner: &crate::SemanticStoreOwner,
    source: crate::ExecutableSourceIdentity,
    file: jai_base::FileId,
) -> crate::SemanticSourceImage {
    crate::test_fixtures::source_projection(
        owner,
        Some(jai_codetree::CodeSemanticOwner {
            source: source.owner,
            file,
            revision: source.revision,
        }),
        crate::TargetSpec::linux_x86_64(),
    )
    .snapshot()
    .unwrap()
}

#[test]
fn owner_preparation_rejects_a_changed_builder_substitution() {
    let owner = crate::SemanticStoreOwner::new();
    let issuer = owner.owner_id();
    let mut stores = owner.write();
    let crate::SemanticSourceStores {
        types,
        constants,
        aggregates,
    } = stores.fixture_stores_mut();
    let template = aggregates.declare(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Changed_Substitution_Box".into(),
        source_fingerprint: 998,
    });
    let identity = crate::generic_parameter_identity([98; 32], &[], 0, "T");
    {
        let definition = aggregates.get_mut(template).expect("template");
        definition.source_complete = true;
        definition.publish_test_fields(Vec::new());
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
            identity: Some(identity),
            default: crate::GenericParameterDefault::Absent,
        });
    }
    let s32 = types.intern(Type::Primitive(crate::PrimitiveType::S32));
    let u8 = types.intern(Type::Primitive(crate::PrimitiveType::U8));
    let original_arguments = [AggregateArgument::Type(s32)];
    let changed_arguments = [AggregateArgument::Type(u8)];
    let substitution = aggregates
        .substitution_from_arguments(template, &original_arguments, types)
        .expect("the original substitution is complete");
    let changed_substitution = aggregates
        .substitution_from_arguments(template, &changed_arguments, types)
        .expect("the changed substitution is complete");
    let crate::AggregateNominalRequest::Reserved(reservation) = aggregates
        .reserve_instance_with_context(
            issuer,
            template,
            &original_arguments,
            crate::AggregateConstructionContext::context_free(substitution),
            types,
            constants,
        )
        .expect("reserve the original instance")
    else {
        panic!("the first request reserves the instance");
    };
    let mut builder = reservation.begin_member_completion();
    drop(stores);
    builder
        .complete_fields_from_template()
        .expect("the instance has a complete field product");
    builder.context = std::sync::Arc::new(
        super::super::AggregateConstructionContext::context_free(changed_substitution),
    );
    let builder_address = &*builder as *const AggregateInstanceBuilder;
    let selected = owner.records().input_receipt();

    let refusal = match owner.prepare_instance_finalization(builder, &selected) {
        Err(refusal) => refusal,
        Ok(_) => panic!("a builder with a different substitution cannot be prepared"),
    };
    assert_eq!(
        refusal.reason,
        AggregateFinalizationInputReason::SubstitutionChanged
    );
    assert!(std::ptr::eq(refusal.input.as_ref(), builder_address));
}

#[test]
fn captured_enum_identity_tracks_the_selected_procedure_and_reuses_the_same_context() {
    let owner = crate::SemanticStoreOwner::new();
    let template = owner.declare_aggregate(crate::AggregateKey {
        kind: crate::AggregateKind::Enum,
        qualified_name: "Captured_Choice".into(),
        source_fingerprint: 9981,
    });
    owner
        .write()
        .aggregates_mut()
        .set_source(
            template,
            crate::AggregateSourceId::new(9981, jai_base::TextRange::new(0, 1)),
        )
        .unwrap();
    let underlying = owner.intern_type(Type::Primitive(crate::PrimitiveType::U8));
    {
        let mut stores = owner.write();
        let definition = stores.aggregates_mut().get_mut(template).unwrap();
        definition.underlying = Some(underlying);
        definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
        definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
            crate::MemberProductBuilder::new().finish(),
        );
    }
    let source = crate::ExecutableSourceIdentity {
        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: jai_base::UnitId(17),
            instance: jai_base::UnitInstanceFingerprint([0x31; 32]),
        }),
        revision: jai_base::SourceRevision(4),
    };
    let declaration = crate::ExecutableProviderDeclaration {
        source,
        declaration_slot: 3,
        declaration_fingerprint: [0x42; 32],
    };
    let unit = source.source_domain().instance().unwrap();
    let file = jai_base::FileId(17);
    let mut issuer = crate::DeclarationIdentityIssuer::new(
        jai_base::SourceOwnerIdentity::Instance((unit, crate::FileNamespaceId::Standalone {
            unit,
            file,
        })),
        file,
    );
    let definitions = (0..3).map(|_| issuer.issue().unwrap()).collect::<Vec<_>>();
    let scope = crate::LogicalScopeIdentity::from_issued_scope(
        source.source_domain(),
        file,
        crate::ScopeIdentityIssuer::default().issue(),
    );
    let selected = |ordinal: usize| crate::CapturedAggregateOwner::Procedure {
        selected: crate::CapturedProcedureIdentity {
            definition: definitions[ordinal].clone(),
            selected: crate::ExecutableCallableIdentity {
                origin: crate::ExecutableCallableOrigin::Declaration {
                    provider: declaration,
                    body_slot: 5,
                    body_fingerprint: [0x75; 32],
                },
                specialization: Some(crate::ExecutableCallableSpecialization {
                    body_bindings: None,
                    body_version: None,
                    substitution: crate::Substitution::default(),
                    specialization: Vec::new(),
                }),
            },
        },
        procedure_literals: BTreeMap::new(),
    };
    let context = |ordinal| {
        crate::CapturedAggregateContext::new(
            owner.universe_id(),
            definitions[0].clone(),
            declaration,
            scope,
            source_image(&owner, source, file),
            owner.records().selected_values([underlying], []).unwrap(),
            vec![selected(ordinal)],
        )
        .expect("selected procedure context")
    };
    let first_context =
        crate::AggregateConstructionContext::source(crate::Substitution::default(), context(1));
    let second_context =
        crate::AggregateConstructionContext::source(crate::Substitution::default(), context(2));

    let crate::AggregateNominalRequest::Reserved(first) = owner
        .reserve_instance_with_context(template, &[], first_context.clone())
        .expect("first captured enum reservation")
    else {
        panic!("first selected procedure must reserve its enum instance");
    };
    let crate::AggregateNominalRequest::Reserved(second) = owner
        .reserve_instance_with_context(template, &[], second_context)
        .expect("second captured enum reservation")
    else {
        panic!("a different selected procedure must get its own enum instance");
    };
    assert_ne!(first.id(), second.id());
    let original_shell = Arc::clone(first.shell());
    assert_eq!(original_shell.instance_context(), Some(first.context()));
    assert!(Arc::ptr_eq(
        original_shell.instance.as_ref().unwrap().context_arc(),
        &first.context,
    ));

    let crate::AggregateNominalRequest::Constructing(reused) = owner
        .reserve_instance_with_context(template, &[], first_context)
        .expect("repeat captured enum reservation")
    else {
        panic!("the original context must observe its constructing instance");
    };
    assert_eq!(reused.id(), first.id());

    let mut builder = first.begin_member_completion();
    {
        let stores = owner.read();
        builder
            .complete_enum(
                underlying,
                crate::EnumMemberPublication::complete(crate::EnumMemberBuilder::new()),
                &stores.types,
                &stores.constants,
            )
            .unwrap();
    }
    let mut prepared = owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
        .unwrap();
    let finalized = owner
        .admit_instance_finalization(&mut prepared)
        .unwrap()
        .apply()
        .release();
    assert_eq!(finalized.aggregate_id(), reused.id());
    let image = owner.snapshot();
    image
        .aggregates()
        .verify()
        .expect("a completed captured enum is a valid frozen aggregate");
    let instance_type = owner.intern_type(Type::Aggregate {
        definition: reused.id(),
        arguments: Vec::new(),
    });
    let template_type = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: Vec::new(),
    });
    let frozen = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let selected = frozen
        .image_records()
        .selected_values([template_type], [])
        .unwrap();
    let projected = frozen
        .project_value_data(&owner, &selected, [instance_type], [])
        .expect("instance values do not demand the uninstantiated template's values");
    assert!(projected.receipt().type_ids().any(|ty| ty == template_type));
    assert_eq!(
        projected.concrete_aggregate_ids().collect::<Vec<_>>(),
        vec![reused.id()],
        "the retained template proof is not an executable content demand"
    );
    assert!(matches!(
        frozen.project_value_data(&owner, &selected, [instance_type, template_type], []),
        Err(crate::SemanticInputError::MemberProductUnavailable {
            aggregate,
            error: crate::MemberProductUnavailable::Pending,
        }) if aggregate == template
    ));
    assert!(Arc::ptr_eq(
        &projected.records().aggregate_record(template).unwrap(),
        image.aggregates().get(template).unwrap(),
    ));
    assert!(
        projected
            .records()
            .aggregate_record(reused.id())
            .unwrap()
            .enum_members()
            .is_ok()
    );
    let projected_instance = projected.records().aggregate_record(reused.id()).unwrap();
    assert_eq!(
        projected_instance.instance_context(),
        original_shell.instance_context(),
    );
    assert!(Arc::ptr_eq(
        projected_instance.instance.as_ref().unwrap().context_arc(),
        original_shell.instance.as_ref().unwrap().context_arc(),
    ));
    let mut incomplete = image.aggregates().get(reused.id()).unwrap().clone();
    Arc::make_mut(&mut incomplete).enum_members = crate::EnumMemberPublication::Pending;
    let mut corrupted = image.aggregates().clone();
    corrupted.restore(reused.id(), incomplete);
    assert!(
        corrupted.verify().is_err(),
        "a finalized enum must retain its completed enum product"
    );
}
#[test]
fn captured_instance_keys_retain_logical_definitions_and_separate_exact_inputs() {
    let owner = crate::SemanticStoreOwner::new();
    let template = owner.declare_aggregate(crate::AggregateKey {
        kind: crate::AggregateKind::Enum,
        qualified_name: "Captured".into(),
        source_fingerprint: 9982,
    });
    let unit = jai_base::UnitId(18);
    let file = jai_base::FileId(18);
    let mut issuer = crate::DeclarationIdentityIssuer::new(
        jai_base::SourceOwnerIdentity::Instance((unit, crate::FileNamespaceId::Standalone {
            unit,
            file,
        })),
        file,
    );
    let definitions = (0..5).map(|_| issuer.issue().unwrap()).collect::<Vec<_>>();
    let definition = |ordinal: usize| definitions[ordinal].clone();
    let scope = crate::LogicalScopeIdentity::from_issued_scope(
        jai_base::SourceOwnerIdentity::Instance(unit),
        file,
        crate::ScopeIdentityIssuer::default().issue(),
    );
    let provider = |revision, declaration_slot, fingerprint| crate::ExecutableProviderDeclaration {
        source: crate::ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(18),
                instance: jai_base::UnitInstanceFingerprint([0x31; 32]),
            }),
            revision: jai_base::SourceRevision(revision),
        },
        declaration_slot,
        declaration_fingerprint: [fingerprint; 32],
    };
    let context = |definition,
                   declaration,
                   parent_definition: crate::LogicalDeclarationIdentity,
                   parent_declaration| {
        let parent = crate::CapturedAggregateContext::new(
            owner.universe_id(),
            parent_definition.clone(),
            parent_declaration,
            scope,
            source_image(&owner, parent_declaration.source, file),
            owner.records().input_receipt(),
            Vec::new(),
        )
        .unwrap();
        crate::CapturedAggregateContext::new(
            owner.universe_id(),
            definition,
            declaration,
            scope,
            source_image(&owner, declaration.source, file),
            owner.records().input_receipt(),
            vec![crate::CapturedAggregateOwner::Aggregate {
                definition: parent_definition,
                declaration: parent_declaration,
                context: Arc::new(crate::AggregateConstructionContext::source(
                    crate::Substitution::default(),
                    parent,
                )),
            }],
        )
        .unwrap()
    };
    let original = context(
        definition(1),
        provider(1, 3, 4),
        definition(2),
        provider(1, 0, 5),
    );
    let moved = context(
        definition(1),
        provider(2, 7, 6),
        definition(2),
        provider(2, 4, 7),
    );
    let fresh = context(
        definition(3),
        provider(1, 3, 4),
        definition(2),
        provider(1, 0, 5),
    );
    let fresh_parent = context(
        definition(1),
        provider(1, 3, 4),
        definition(4),
        provider(1, 0, 5),
    );
    let key = |context: &crate::CapturedAggregateContext| {
        let records = owner.write();
        records
            .aggregates
            .instance_key_for_context(
                template,
                &crate::AggregateConstructionContext::source(
                    crate::Substitution::default(),
                    context.clone(),
                ),
                &records.types,
                &records.constants,
            )
            .unwrap()
    };
    assert_eq!(key(&original), key(&moved));
    assert_ne!(key(&original), key(&fresh));
    assert_ne!(key(&original), key(&fresh_parent));
    assert_eq!(
        original, moved,
        "source coordinates do not replace the issued definition and scope"
    );
    let crate::AggregateNominalRequest::Reserved(first) = owner
        .reserve_instance_with_context(
            template,
            &[],
            crate::AggregateConstructionContext::source(crate::Substitution::default(), original),
        )
        .unwrap()
    else {
        panic!("the original construction reserves its nominal identity");
    };
    let crate::AggregateNominalRequest::Constructing(reused) = owner
        .reserve_instance_with_context(
            template,
            &[],
            crate::AggregateConstructionContext::source(crate::Substitution::default(), moved),
        )
        .unwrap()
    else {
        panic!("the same semantic input must reuse its original construction");
    };
    assert_eq!(reused.id(), first.id());
    assert_eq!(
        owner.write().aggregates.get(first.id()).unwrap().id,
        first.id()
    );
}

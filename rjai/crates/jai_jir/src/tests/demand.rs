//! Initializer constants demanded through types, generics, associated values and nested constants.

use super::*;

#[test]
fn demanded_associated_array_metadata_refuses_a_genuinely_unresolved_element() {
    let mut types = TypeInterner::new();
    let unresolved = types.intern(Type::Unknown {
        name: "Missing_Callback".into(),
    });
    let array = types.intern(Type::FixedArray {
        element: unresolved,
        length: 2,
    });
    let mut aggregates = AggregateStore::new();
    let definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "UnresolvedAssociated".into(),
        source_fingerprint: 4302,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, definition);
    let mut associated = jai_semantic_model::MemberProductBuilder::new();
    associated
        .push(jai_semantic_model::AggregateMemberRecord::compiler_owned(
            jai_semantic_model::AggregateMemberId {
                source: jai_semantic_model::AggregateSourceId::new(
                    4302,
                    jai_base::TextRange::new(0, 1),
                ),
                range: jai_base::TextRange::new(0, 1),
                ordinal: 0,
            },
            "CALLBACKS".into(),
            jai_semantic_model::AggregateDeclaration {
                ty: jai_semantic_model::AggregateDeclarationType::Final(array),
                value: jai_semantic_model::AggregateDeclarationValue::OwnedConstant,
            },
        ))
        .unwrap();
    aggregates
        .get_mut(definition)
        .unwrap()
        .set_associated_declarations(associated.finish());
    let aggregate = types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(4302), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(aggregate, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let constants = ConstantInterner::new();
    let target = TargetSpec::linux_x86_64();
    let errors = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None)
        .validate_function(&function)
        .unwrap_err();
    assert!(
        errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::Context { source, .. }
                if matches!(&source.kind, VerifyErrorKind::TypeShape {
                    type_id, reason: VerifyTypeShapeReason::Unresolved, ..
                } if *type_id == unresolved)
        )),
        "unresolved associated metadata must be refused: {errors:?}"
    );
}

#[test]
fn demanded_initializer_constants_follow_procedure_generics_and_associated() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let nested = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Nested".into(),
        source_fingerprint: 21,
    });
    let mut constants = ConstantInterner::new();
    let associated_value = constants.intern(ConstantValue::Integer(9.into()));
    let default = constants.intern(ConstantValue::Integer(3.into()));
    aggregates.get_mut(nested).unwrap().append_test_field((
        "n".into(),
        jai_semantic_model::FieldSpec {
            ty: jai_semantic_model::FieldTypeSpec::Known(s32),
            initialization: jai_semantic_model::FieldInitializationSpec::DeclaredDefault(default),
            union_tag: None.into(),
            layout: jai_semantic_model::AggregateMemberLayout {
                alignment: None,
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            },
            exposure: jai_semantic_model::AggregateMemberExposure::Direct,
        },
        Vec::new(),
    ));
    let mut associated = jai_semantic_model::MemberProductBuilder::new();
    associated
        .push(jai_semantic_model::AggregateMemberRecord::compiler_owned(
            jai_semantic_model::AggregateMemberId {
                source: jai_semantic_model::AggregateSourceId::new(
                    21,
                    jai_base::TextRange::new(0, 1),
                ),
                range: jai_base::TextRange::new(0, 1),
                ordinal: 0,
            },
            "N".into(),
            jai_semantic_model::AggregateDeclaration {
                ty: jai_semantic_model::AggregateDeclarationType::Final(s32),
                value: jai_semantic_model::AggregateDeclarationValue::Constant(associated_value),
            },
        ))
        .expect("associated declaration");
    aggregates
        .get_mut(nested)
        .unwrap()
        .set_associated_declarations(associated.finish());
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, nested);
    let nested_ty = types.intern(Type::Aggregate {
        definition: nested,
        arguments: Vec::new(),
    });
    let procedure = types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![nested_ty],
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: vec![jai_semantic_model::GenericParameter {
            name: "T".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(nested_ty),
            restriction: None,
            compile_time: false,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }],
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut source_db = jai_base::SourceDb::new();
    let source_file = source_db.add_file("rjai-jir://demand-extent", b"N".to_vec());
    let source_file = source_db
        .get(source_file)
        .expect("extent fixture source was admitted")
        .clone();
    let source = std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(
        jai_base::UnitInstanceFingerprint::standalone(
            &source_file.path,
            "test",
            "jir-demand",
            "test",
        ),
        source_file,
        &[],
    ));
    let operand =
        jai_semantic_model::ConstantOperand::from_snapshot(source, jai_base::TextRange::new(0, 1))
            .expect("N extent range belongs to retained source");
    let symbolic = types.intern(Type::FixedArraySymbolic {
        element: nested_ty,
        length: "N".into(),
        generic: None,
        extent: jai_semantic_model::ConstantExpression::new(
            operand,
            jai_semantic_model::ConstantExpressionKind::Name("N".into()),
        ),
    });
    let holder = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Holder".into(),
        source_fingerprint: 22,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, holder);
    let holder_ty = types.intern(Type::Aggregate {
        definition: holder,
        arguments: Vec::new(),
    });
    aggregates.get_mut(holder).unwrap().append_test_field((
        "proc".into(),
        jai_semantic_model::test_fixtures::default_field(procedure),
        Vec::new(),
    ));
    aggregates.get_mut(holder).unwrap().append_test_field((
        "extent".into(),
        jai_semantic_model::test_fixtures::default_field(symbolic),
        Vec::new(),
    ));
    let function = {
        let mut builder = FunctionBuilder::new(SignatureId(4301), ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let entry = builder.create_block();
        let place = builder.add_stack_place(holder_ty, 8);
        builder.append_alloc_stack(entry, place, None).unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        builder.finish().unwrap()
    };
    let ids = demanded_initializer_constants(&function, &constants, &types, &aggregates)
        .expect("aggregate member products are complete");
    assert!(
        ids.contains(&default),
        "generic-parameter and symbolic-extent nested member default must enter demand: {ids:?}"
    );
    assert!(
        ids.contains(&associated_value),
        "associated constant must enter demand: {ids:?}"
    );
}

#[test]
fn demanded_initializer_constants_refuse_a_pending_associated_product() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let aggregate = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PendingAssociated".into(),
        source_fingerprint: 24,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, aggregate);
    aggregates
        .get_mut(aggregate)
        .unwrap()
        .set_body_members_pending();
    let aggregate_type = types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(4304), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(aggregate_type, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();

    assert_eq!(
        demanded_initializer_constants(&function, &ConstantInterner::new(), &types, &aggregates,),
        Err(DemandError::PendingAggregateMembers(aggregate))
    );
}

#[test]
fn demanded_initializer_constants_refuse_a_pending_physical_field_product() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let aggregate = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PendingFields".into(),
        source_fingerprint: 25,
    });
    aggregates
        .get_mut(aggregate)
        .unwrap()
        .set_body_members_pending();
    let aggregate_type = types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(4305), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(aggregate_type, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();

    assert_eq!(
        demanded_initializer_constants(&function, &ConstantInterner::new(), &types, &aggregates,),
        Err(DemandError::PendingAggregateMembers(aggregate))
    );
}

#[test]
fn demanded_initializer_constants_do_not_request_fields_from_enums_or_interfaces() {
    let mut types = TypeInterner::new();
    let underlying = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let mut builder = FunctionBuilder::new(SignatureId(4306), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    for (ordinal, kind) in [AggregateKind::Enum, AggregateKind::Interface]
        .into_iter()
        .enumerate()
    {
        let aggregate = aggregates.declare(jai_semantic_model::AggregateKey {
            kind,
            qualified_name: format!("NonPhysical{ordinal}"),
            source_fingerprint: 26 + ordinal as u64,
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition
            .set_associated_declarations(jai_semantic_model::MemberProductBuilder::new().finish());
        if kind == AggregateKind::Enum {
            definition.underlying = Some(underlying);
        }
        let aggregate_type = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let place = builder.add_stack_place(aggregate_type, 8);
        builder.append_alloc_stack(entry, place, None).unwrap();
    }
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();

    assert!(
        demanded_initializer_constants(&function, &ConstantInterner::new(), &types, &aggregates,)
            .expect("enum and interface declarations have no physical fields")
            .is_empty()
    );
}

#[test]
fn demanded_initializer_constants_follow_generic_default_values() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let default_value = constants.intern(ConstantValue::Integer(17.into()));
    let procedure = types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: vec![jai_semantic_model::GenericParameter {
            name: "N".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(s32),
            restriction: None,
            compile_time: true,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Value(
                jai_semantic_model::TypedConstant {
                    ty: s32,
                    value: default_value,
                },
            ),
        }],
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut aggregates = AggregateStore::new();
    let holder = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Holder".into(),
        source_fingerprint: 23,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, holder);
    aggregates.get_mut(holder).unwrap().append_test_field((
        "proc".into(),
        jai_semantic_model::test_fixtures::default_field(procedure),
        Vec::new(),
    ));
    let holder_ty = types.intern(Type::Aggregate {
        definition: holder,
        arguments: Vec::new(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(4302), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(holder_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(
        demanded_initializer_constants(&function, &constants, &types, &aggregates)
            .expect("aggregate member products are complete")
            .contains(&default_value)
    );
}

#[test]
fn demanded_initializer_constants_follow_constants_referenced_by_constants() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let member_default = constants.intern(ConstantValue::Integer(7.into()));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Pair".into(),
        source_fingerprint: 29,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    aggregates.get_mut(pair).unwrap().append_test_field((
        "value".into(),
        jai_semantic_model::FieldSpec {
            ty: jai_semantic_model::FieldTypeSpec::Known(s32),
            initialization: jai_semantic_model::FieldInitializationSpec::DeclaredDefault(
                member_default,
            ),
            union_tag: None.into(),
            layout: jai_semantic_model::AggregateMemberLayout {
                alignment: None,
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            },
            exposure: jai_semantic_model::AggregateMemberExposure::Direct,
        },
        Vec::new(),
    ));
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    // Only the aggregate constant is mentioned by an instruction. Its field
    // constant is reachable through no type, so a types-only walk drops it
    // and execution later reports it missing from the constant environment.
    let field = constants.intern(ConstantValue::Integer(41.into()));
    let aggregate = constants.intern(ConstantValue::Aggregate {
        ty: pair_ty,
        fields: vec![(Some("value".into()), field)],
    });
    let mut builder = FunctionBuilder::new(SignatureId(4303), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    builder
        .append_constant(entry, pair_ty, aggregate, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let demanded = demanded_initializer_constants(&function, &constants, &types, &aggregates)
        .expect("aggregate member products are complete");
    assert!(demanded.contains(&aggregate));
    assert!(
        demanded.contains(&field),
        "aggregate field constant was not demanded: {demanded:?}"
    );
    assert!(
        demanded.contains(&member_default),
        "member initializer was not demanded: {demanded:?}"
    );
}

#[test]
fn emitted_pointer_forward_does_not_export_the_layout_required_by_stride() {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use jai_semantic_model::SemanticStoreOwner;

    let owner = SemanticStoreOwner::new();
    let word = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let (definition, element) = jai_semantic_model::test_fixtures::struct_record(
        &owner,
        "Element",
        vec![(
            "word".into(),
            jai_semantic_model::test_fixtures::default_field(word),
            vec![],
        )],
        true,
    );
    let other = owner.intern_type(Type::Pointer {
        pointee: word,
        typed: true,
    });
    let image = owner
        .construction_for_image(Arc::new(owner.snapshot()))
        .unwrap()
        .seal()
        .unwrap();
    let pointer = owner.intern_type(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let records = image.image_records();
    assert!(records.type_record(pointer).is_none());
    let helpers = owner.records();
    let selected = records.selected_values([], []).unwrap();

    for stride in [false, true] {
        let sig = SignatureId(0);
        let mut builder = FunctionBuilder::new(sig, ExecutableSignature {
            parameters: vec![other, word],
            returns: vec![pointer],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = builder.create_block();
        let raw = builder
            .add_block_parameter(block, other, ValueClass::Runtime)
            .unwrap();
        let offset = builder
            .add_block_parameter(block, word, ValueClass::Runtime)
            .unwrap();
        let address = builder
            .append_cast(block, pointer, raw, CastKind::Pointer, None)
            .unwrap();
        let result = if stride {
            builder
                .append_pointer_offset(block, pointer, address, offset, false, None)
                .unwrap()
        } else {
            address
        };
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        let function = builder.finish().unwrap();
        let (inline, descriptive) = crate::demand::emitted_body_layout_roots(&function, |ty| {
            records.type_record(ty).or_else(|| helpers.type_record(ty))
        })
        .unwrap();
        if stride {
            assert!(
                matches!(crate::demand::emitted_body_layout_roots(&function, |ty| records.type_record(ty)), Err(jai_semantic_model::SemanticInputError::MissingType(ty)) if ty == pointer)
            );
        }
        assert_eq!(inline.contains(&element), stride);
        assert_eq!(descriptive, BTreeSet::new());
        let roots = function_mentioned_types_with(&function, |_| None);
        let data = image
            .project_emitted_body_data(&owner, &selected, roots, [], inline, descriptive)
            .unwrap();
        assert!(data.records().type_record(pointer).is_some());
        assert!(data.records().aggregate_identity(definition).is_some());
        assert_eq!(
            data.concrete_aggregate_ids().any(|id| id == definition),
            stride
        );
        if !stride {
            let frozen = crate::FrozenSemanticImage::from_image_records_with_roots(
                &data.records(),
                jai_semantic_model::TargetSpec::linux_x86_64(),
                jai_semantic_model::MetadataOwnerId(1),
                [],
                [],
                crate::FrozenSemanticRoots::default(),
                [&function],
            )
            .unwrap();
            assert!(frozen.get_aggregate(definition).is_none());
            assert!(frozen.has_nominal_aggregate(definition));
            assert!(frozen.demand_manifest().code_layout_types().is_empty());
            crate::TypedConstantEnvironment::from_frozen(&frozen)
                .validate_function(&function)
                .expect("certify from selected nominal identity alone");
        }
        if stride {
            assert!(Arc::ptr_eq(
                &data.records().aggregate_record(definition).unwrap(),
                &records.aggregate_record(definition).unwrap()
            ));
        }
    }
}

#[test]
fn code_value_stringification_requires_no_node_layout() {
    use jai_semantic_model::PrimitiveType;

    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let code = owner.intern_type(Type::Primitive(PrimitiveType::Code));
    let string = owner.intern_type(Type::Primitive(PrimitiveType::String));
    let mut builder = FunctionBuilder::new(SignatureId(0), ExecutableSignature {
        parameters: vec![code],
        returns: vec![string],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, code, ValueClass::Runtime)
        .unwrap();
    let text = builder
        .append_compile_time_value(
            entry,
            string,
            CompileTimeOp::CompilerCodeToString { code: value },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![text] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let snapshot = owner.snapshot();
    let frozen = crate::FrozenSemanticImage::from_function(
        snapshot,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        [],
        [],
        &function,
    )
    .unwrap();
    assert!(frozen.demand_manifest().code_layout_types().is_empty());
    crate::TypedConstantEnvironment::from_frozen(&frozen)
        .validate_function(&function)
        .unwrap();
}

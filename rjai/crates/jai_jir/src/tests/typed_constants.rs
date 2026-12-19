//! Typed constant verification and the aggregate metadata it demands.

use super::*;

#[test]
fn typed_constant_verifier_rejects_unknown_nested_aggregate_fields() {
    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let record = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Record".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, record);
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    aggregates.get_mut(record).unwrap().append_test_field((
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(integer),
        Vec::new(),
    ));
    let mut constants = ConstantInterner::new();
    let leaf = constants.intern(ConstantValue::Integer(1.into()));
    let malformed = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![(Some("missing".into()), leaf)],
    });
    let mut builder = FunctionBuilder::new(SignatureId(700), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![record_ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, record_ty, malformed, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = verify_typed(
        &function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| matches!(&error.kind, VerifyErrorKind::Constant {
                reason: VerifyConstantReason::Field {
                    reason: VerifyConstantFieldReason::Unknown,
                    ..
                },
                ..
            })),
        "errors: {errors:?}"
    );
}

#[test]
fn typed_constant_procedures_use_procedure_value_signature_rules() {
    let mut types = TypeInterner::new();
    let integer = types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    let actual_identity = jai_semantic_model::GenericParameterId([1; 32]);
    let expected_identity = jai_semantic_model::GenericParameterId([2; 32]);
    let actual_parameter = types.intern(Type::Parameter {
        name: "$T".into(),
        identity: actual_identity,
    });
    let expected_parameter = types.intern(Type::Parameter {
        name: "$U".into(),
        identity: expected_identity,
    });
    let actual_procedure = types.intern(Type::Procedure {
        parameters: vec![jai_semantic_model::ProcedureParameter {
            name: Some("value".into()),
            ty: actual_parameter,
            default_source: None,
            using: false,
            policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
        }],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: vec![jai_semantic_model::GenericParameter {
            name: "T".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: true,
            identity: Some(actual_identity),
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }],
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let expected_procedure = types.intern(Type::Procedure {
        parameters: vec![jai_semantic_model::ProcedureParameter {
            name: Some("value".into()),
            ty: expected_parameter,
            default_source: None,
            using: false,
            policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
        }],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: vec![jai_semantic_model::GenericParameter {
            name: "U".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: true,
            identity: Some(expected_identity),
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }],
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let with_default = types.intern(Type::Procedure {
        parameters: vec![jai_semantic_model::ProcedureParameter {
            name: Some("value".into()),
            ty: integer,
            default_source: Some(jai_semantic_model::ProcedureDefaultSource {
                header: jai_semantic_model::ExecutableProviderDeclaration {
                    source: jai_semantic_model::ExecutableSourceIdentity {
                        owner: jai_base::SourceOwnerIdentity::Instance(
                            jai_base::InstanceSourceOwner {
                                unit: jai_base::UnitId(1),
                                instance: jai_base::UnitInstanceFingerprint::standalone(
                                    "/fixture/typed-constant.jai",
                                    "test",
                                    "test",
                                    "user",
                                ),
                            },
                        ),
                        revision: jai_base::SourceRevision(1),
                    },
                    declaration_slot: 0,
                    declaration_fingerprint: [0x71; 32],
                },
                slot: 0,
            }),
            using: false,
            policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
        }],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let without_default = types.intern(Type::Procedure {
        parameters: vec![jai_semantic_model::ProcedureParameter {
            name: Some("value".into()),
            ty: integer,
            default_source: None,
            using: false,
            policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
        }],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });

    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let callable = |slot| jai_semantic_model::ExecutableCallableIdentity {
        origin: jai_semantic_model::ExecutableCallableOrigin::Declaration {
            provider: jai_semantic_model::ExecutableProviderDeclaration {
                source: jai_semantic_model::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(slot),
                        instance: jai_base::UnitInstanceFingerprint([slot as u8; 32]),
                    }),
                    revision: jai_base::SourceRevision(1),
                },
                declaration_slot: slot,
                declaration_fingerprint: [slot as u8; 32],
            },
            body_slot: slot,
            body_fingerprint: [slot as u8; 32],
        },
        specialization: None,
    };
    let generic_procedure = ConstantValue::Procedure {
        symbol: "generic".into(),
        ty: actual_procedure,
        callable: callable(1),
    };
    assert!(
        crate::typed_constants::verify_constant_leaf_value(
            &generic_procedure,
            expected_procedure,
            &types,
            &aggregates,
            &target,
            None,
        )
        .is_ok(),
        "alpha-equivalent generic procedure constants must be accepted"
    );

    let default_mismatch = ConstantValue::Procedure {
        symbol: "default_mismatch".into(),
        ty: with_default,
        callable: callable(2),
    };
    assert!(
        crate::typed_constants::verify_constant_leaf_value(
            &default_mismatch,
            without_default,
            &types,
            &aggregates,
            &target,
            None,
        )
        .is_ok(),
        "procedure-value compatibility ignores implementation defaults"
    );
    let without_default = ConstantValue::Procedure {
        symbol: "without_default".into(),
        ty: without_default,
        callable: callable(3),
    };
    assert!(
        crate::typed_constants::verify_constant_leaf_value(
            &without_default,
            with_default,
            &types,
            &aggregates,
            &target,
            None,
        )
        .is_ok(),
        "procedure-value compatibility ignores type-use defaults in either direction"
    );
}
#[test]
fn typed_constant_verifier_rejects_positional_member_reassignment() {
    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let record = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Record".into(),
        source_fingerprint: 2,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, record);
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(record)
        .unwrap()
        .publish_test_fields(vec![
            (
                "first".into(),
                jai_semantic_model::test_fixtures::default_field(integer),
                Vec::new(),
            ),
            (
                "second".into(),
                jai_semantic_model::test_fixtures::default_field(integer),
                Vec::new(),
            ),
        ]);
    let mut constants = ConstantInterner::new();
    let first = constants.intern(ConstantValue::Integer(1.into()));
    let second = constants.intern(ConstantValue::Integer(2.into()));
    let duplicate = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![(Some("first".into()), first), (None, second)],
    });
    let mut builder = FunctionBuilder::new(SignatureId(701), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![record_ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, record_ty, duplicate, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = verify_typed(
        &function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::Constant {
                reason: VerifyConstantReason::Field {
                    name: Some(name),
                    reason: VerifyConstantFieldReason::Duplicate,
                    ..
                },
                ..
            } if name == "first"
        )),
        "errors: {errors:?}"
    );
}

#[test]
fn typed_constant_environment_accepts_qualified_enum_member_defaults() {
    use jai_semantic_model::test_fixtures::{default_field, enum_record, struct_record};
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let backing = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::U32));
    let (_, event_type) = enum_record(&owner, "Event_Type", backing, &[
        ("UNINITIALIZED", 0),
        ("READY", 1),
    ]);
    let (_, key_code) = enum_record(&owner, "Key_Code", backing, &[
        ("UNKNOWN", 0),
        ("ENTER", 13),
    ]);
    let zero = owner.intern_constant(ConstantValue::Integer(0.into()));
    let default = |ty| {
        let mut f = default_field(ty);
        f.initialization = jai_semantic_model::FieldInitializationSpec::DeclaredDefault(zero);
        f
    };
    struct_record(
        &owner,
        "Event",
        vec![
            ("type".into(), default(event_type), vec![]),
            ("key_code".into(), default(key_code), vec![]),
        ],
        true,
    );
    let records = owner.records();
    let event_definition = records
        .aggregate_records()
        .into_iter()
        .find(|definition| definition.key.qualified_name == "Event")
        .map(|definition| definition.id)
        .expect("Event declaration");
    let event = records
        .aggregate_record(event_definition)
        .expect("Event source record");
    let fields = event.template_fields().expect("source field members");
    for (field_name, enum_member_name) in [("type", "UNINITIALIZED"), ("key_code", "UNKNOWN")] {
        let field = fields
            .members()
            .iter()
            .find(|field| field.name == field_name)
            .expect("defaulted Event field");
        let jai_semantic_model::FieldInitializationSpec::DeclaredDefault(default) =
            field.payload.initialization
        else {
            panic!("source field default was not captured");
        };
        let jai_semantic_model::FieldTypeSpec::Known(field_type) = field.payload.ty else {
            panic!("explicit enum field type is unresolved");
        };
        let field_type_record = records.type_record(field_type);
        let Some(Type::Aggregate {
            definition: enum_definition,
            ..
        }) = field_type_record.as_deref()
        else {
            panic!("Event field is not an enum type");
        };
        let enum_definition = records
            .aggregate_record(*enum_definition)
            .expect("Event enum record");
        let enum_members = enum_definition.enum_members().expect("enum members");
        let expected = enum_members
            .members()
            .iter()
            .find(|member| member.name == enum_member_name)
            .map(|member| member.payload.value)
            .expect("named enum default");
        assert_eq!(default, expected, "{field_name} selects its enum member");
    }
    let event_type = records
        .find_type(&Type::Aggregate {
            definition: event_definition,
            arguments: Vec::new(),
        })
        .expect("Event type");
    let stores = owner.snapshot();
    let mut builder = FunctionBuilder::new(SignatureId(4210), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(event_type, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    verify_typed(
        &function,
        stores.constants(),
        stores.types(),
        stores.aggregates(),
        &TargetSpec::linux_x86_64(),
    )
    .expect("qualified enum defaults must survive demanded metadata validation");
}

#[test]
fn typed_constant_environment_rejects_a_constructing_aggregate_shell() {
    let mut aggregates = AggregateStore::new();
    let base = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Node".into(),
        source_fingerprint: 7,
    });
    aggregates
        .set_source(
            base,
            jai_semantic_model::AggregateSourceId::new(7, TextRange::new(0, 4)),
        )
        .unwrap();
    aggregates
        .get_mut(base)
        .unwrap()
        .parameters
        .push(jai_semantic_model::GenericParameter {
            name: "T".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        });
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let constants = ConstantInterner::new();
    let arguments = [jai_semantic_model::AggregateArgument::Type(element)];
    let substitution = aggregates
        .substitution_from_arguments(base, &arguments, &types)
        .unwrap();
    let owner = jai_semantic_model::SemanticStoreOwner::from_fixture_stores(
        jai_semantic_model::SemanticSourceStores {
            types,
            aggregates,
            constants,
        },
    );
    let jai_semantic_model::AggregateNominalRequest::Reserved(reservation) = owner
        .reserve_instance_with_context(
            base,
            &arguments,
            jai_semantic_model::AggregateConstructionContext::context_free(substitution),
        )
        .unwrap()
    else {
        panic!("the first instance demand must reserve its nominal shell");
    };
    let shell = reservation.id();
    let mut stores = owner.write();
    let (mut types, mut constants, aggregates) = stores.append_records();
    let shell_type = types.intern(Type::Aggregate {
        definition: shell,
        arguments: arguments.to_vec(),
    });
    let type_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::Type));
    let nominal = constants.intern(ConstantValue::Type(shell_type));
    let mut transport = FunctionBuilder::new(SignatureId(4275), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![type_ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    transport.set_runtime(false);
    let entry = transport.create_block();
    let result = transport
        .append_constant(entry, type_ty, nominal, None)
        .unwrap();
    transport
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let transport = transport.finish().unwrap();
    TypedConstantEnvironment::new(
        &constants,
        &types,
        aggregates,
        &TargetSpec::linux_x86_64(),
        None,
    )
    .validate_function(&transport)
    .expect("returning a compile-time Type does not create a value of its denoted type");

    let mut builder = FunctionBuilder::new(SignatureId(4276), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(shell_type, 4);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = TypedConstantEnvironment::new(
        &constants,
        &types,
        aggregates,
        &TargetSpec::linux_x86_64(),
        None,
    )
    .validate_function(&function)
    .unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::TypeShape { reason: VerifyTypeShapeReason::AggregateNotFinalized, .. }) || matches!(&error.kind, VerifyErrorKind::Context { source, .. } if matches!(&source.kind, VerifyErrorKind::TypeShape { reason: VerifyTypeShapeReason::AggregateNotFinalized, .. }))), "constructing shell type {shell_type:?} was accepted: {errors:?}");
}

#[test]
fn typed_constant_environment_rejects_missing_aggregate_metadata() {
    let mut types = TypeInterner::new();
    let aggregate_type = types.intern(Type::Aggregate {
        definition: AggregateId(0),
        arguments: Vec::new(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(4277), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(aggregate_type, 1);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let constants = ConstantInterner::new();
    let target = TargetSpec::linux_x86_64();
    let missing_aggregates = AggregateStore::new();
    let errors =
        TypedConstantEnvironment::new(&constants, &types, &missing_aggregates, &target, None)
            .validate_function(&function)
            .unwrap_err();
    assert!(
        errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::Context { label, source }
                if label == &format!("aggregate metadata for type {}", aggregate_type.0)
                    && matches!(
                        &source.kind,
                        VerifyErrorKind::TypeShape {
                            type_id,
                            definition: Some(definition),
                            reason: VerifyTypeShapeReason::AggregateMissing,
                        } if *type_id == aggregate_type && *definition == AggregateId(0)
                    )
        )),
        "missing aggregate metadata was accepted: {errors:?}"
    );

    let mut valid_aggregates = AggregateStore::new();
    let definition = valid_aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "ValidAggregate".into(),
        source_fingerprint: 4277,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut valid_aggregates,
        definition,
    );
    assert_eq!(definition, AggregateId(0));
    valid_aggregates
        .get_mut(definition)
        .unwrap()
        .publish_test_fields(Vec::new());
    assert!(
        TypedConstantEnvironment::new(&constants, &types, &valid_aggregates, &target, None,)
            .validate_function(&function)
            .is_ok(),
        "valid aggregate metadata was rejected"
    );
}

#[test]
fn typed_constant_verifier_rejects_nested_leaf_mismatch_and_malformed_indices() {
    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let string = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::String));
    let array_ty = types.intern(Type::FixedArray {
        element: integer,
        length: 2,
    });
    let mut aggregates = AggregateStore::new();
    let inner = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Inner".into(),
        source_fingerprint: 2,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, inner);
    let inner_ty = types.intern(Type::Aggregate {
        definition: inner,
        arguments: Vec::new(),
    });
    aggregates.get_mut(inner).unwrap().append_test_field((
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(integer),
        Vec::new(),
    ));
    let outer = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Outer".into(),
        source_fingerprint: 3,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, outer);
    let outer_ty = types.intern(Type::Aggregate {
        definition: outer,
        arguments: Vec::new(),
    });
    aggregates.get_mut(outer).unwrap().append_test_field((
        "inner".into(),
        jai_semantic_model::test_fixtures::default_field(inner_ty),
        Vec::new(),
    ));
    let mut constants = ConstantInterner::new();
    let wrong_leaf = constants.intern(ConstantValue::String(b"wrong".to_vec()));
    let nested = constants.intern(ConstantValue::Aggregate {
        ty: inner_ty,
        fields: vec![(Some("value".into()), wrong_leaf)],
    });
    let outer_constant = constants.intern(ConstantValue::Aggregate {
        ty: outer_ty,
        fields: vec![(Some("inner".into()), nested)],
    });
    let outer = function_with_constant(outer_ty, outer_constant);
    let errors = verify_typed(
        &outer,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("does not match")),
        "errors: {errors:?}"
    );

    let leaf = constants.intern(ConstantValue::Integer(1.into()));
    let duplicate = constants.intern(ConstantValue::Aggregate {
        ty: array_ty,
        fields: vec![(Some("0".into()), leaf), (Some("0".into()), leaf)],
    });
    let duplicate_function = function_with_constant(array_ty, duplicate);
    let errors = verify_typed(
        &duplicate_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("duplicated")),
        "errors: {errors:?}"
    );

    let out_of_range = constants.intern(ConstantValue::Aggregate {
        ty: array_ty,
        fields: vec![(Some("2".into()), leaf)],
    });
    let out_of_range_function = function_with_constant(array_ty, out_of_range);
    let errors = verify_typed(
        &out_of_range_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("outside")),
        "errors: {errors:?}"
    );

    let wrong_scalar = constants.intern(ConstantValue::Integer(1.into()));
    let wrong_scalar_function = function_with_constant(string, wrong_scalar);
    let errors = verify_typed(
        &wrong_scalar_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("does not match")),
        "errors: {errors:?}"
    );
}

#[test]
fn typed_constant_verifier_rejects_cycles_and_missing_children() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let record = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Recursive".into(),
        source_fingerprint: 4,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, record);
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    aggregates.get_mut(record).unwrap().append_test_field((
        "next".into(),
        jai_semantic_model::test_fixtures::default_field(record_ty),
        Vec::new(),
    ));
    let mut constants = ConstantInterner::new();
    let cycle = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![(Some("next".into()), ConstId::Interned(0))],
    });
    let cycle_function = function_with_constant(record_ty, cycle);
    let errors = verify_typed(
        &cycle_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("cyclic")),
        "errors: {errors:?}"
    );

    let missing = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![(Some("next".into()), ConstId::Interned(999))],
    });
    let missing_function = function_with_constant(record_ty, missing);
    let errors = verify_typed(
        &missing_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("missing")),
        "errors: {errors:?}"
    );
}

#[test]
fn typed_constant_verifier_checks_storage_source_types() {
    use jai_semantic_model::{ConstantStorageBuilder, SemanticStoreOwner};
    for (source_value, valid) in [
        (ConstantValue::Integer(0x0102030405060708u64.into()), true),
        (ConstantValue::Bool(true), false),
    ] {
        let owner = SemanticStoreOwner::new();
        let word = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
        let target = TargetSpec::linux_x86_64();
        let source = owner.intern_constant(source_value);
        let mut builder = ConstantStorageBuilder::zeroed(&owner.records(), &target, word).unwrap();
        builder
            .write(&owner.records(), &target, 0, word, source)
            .unwrap();
        let constant = owner.intern_constant(builder.finish());
        let image = owner.snapshot();
        let function = function_with_constant(word, constant);
        assert_eq!(
            verify_typed(
                &function,
                image.constants(),
                image.types(),
                image.aggregates(),
                &target
            )
            .is_ok(),
            valid,
        );
    }
}

#[test]
fn typed_constant_storage_retains_source_layout_failure() {
    use jai_semantic_model::{ConstantStorageBuilder, LayoutFailureCause, SemanticStoreOwner};

    let owner = SemanticStoreOwner::new();
    let word = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let oversized = owner.intern_type(Type::FixedArray {
        element: word,
        length: u64::MAX,
    });
    let target = TargetSpec::linux_x86_64();
    let source = owner.intern_constant(ConstantValue::Integer(7.into()));
    let mut builder = ConstantStorageBuilder::zeroed(&owner.records(), &target, word).unwrap();
    builder
        .write(&owner.records(), &target, 0, word, source)
        .unwrap();
    let ConstantValue::Storage { ty, storage } = builder.finish() else {
        panic!("expected constant storage");
    };
    let malformed = owner.intern_constant(ConstantValue::Storage {
        ty,
        storage: storage.map_sources(|_| oversized, |id| id),
    });
    let image = owner.snapshot();
    let function = function_with_constant(word, malformed);
    let errors = verify_typed(
        &function,
        image.constants(),
        image.types(),
        image.aggregates(),
        &target,
    )
    .unwrap_err();
    assert!(
        errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::Layout(failure)
                if matches!(failure.cause, LayoutFailureCause::ArrayTooLarge { .. })
        )),
        "layout cause was not retained: {errors:?}"
    );
}

#[test]
fn typed_constant_verifier_enforces_target_integer_domains() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
    let s8_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S8));
    let u64_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let int_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let uint_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let check = |ty, value: BigInt, valid: bool| {
        let mut constants = ConstantInterner::new();
        let constant = constants.intern(ConstantValue::Integer(value));
        let function = function_with_constant(ty, constant);
        let result = verify_typed(&function, &constants, &types, &aggregates, &target);
        assert_eq!(result.is_ok(), valid, "type {ty:?}, result {result:?}");
    };
    check(u8_ty, BigInt::from(-1), false);
    check(u8_ty, BigInt::from(255), true);
    check(u8_ty, BigInt::from(256), false);
    check(s8_ty, BigInt::from(-128), true);
    check(s8_ty, BigInt::from(-129), false);
    check(s8_ty, BigInt::from(128), false);
    check(u64_ty, (BigInt::one() << 64usize) - BigInt::one(), true);
    check(u64_ty, BigInt::one() << 64usize, false);
    check(int_ty, (BigInt::one() << 63usize) - BigInt::one(), true);
    check(int_ty, BigInt::one() << 63usize, false);
    check(uint_ty, (BigInt::one() << 64usize) - BigInt::one(), true);
    check(uint_ty, BigInt::one() << 64usize, false);
}

#[test]
fn typed_constant_verifier_checks_distinct_wrappers_descriptors_and_union_metadata() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let record = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "WrappedRecord".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, record);
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    let wrapped_ty = types.intern(Type::Distinct {
        name: "WrappedRecordAlias".into(),
        nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
        underlying: record_ty,
        variant_flags: 0,
    });
    let view_ty = types.intern(Type::ArrayView { element: s32 });
    let sparse_storage_ty = types.intern(Type::FixedArray {
        element: s32,
        length: 4,
    });
    let wrapped_view_ty = types.intern(Type::Distinct {
        name: "WrappedViewAlias".into(),
        nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
        underlying: view_ty,
        variant_flags: 0,
    });
    let union = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "TaggedValue".into(),
        source_fingerprint: 2,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    aggregates.get_mut(record).unwrap().append_test_field((
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(s32),
        Vec::new(),
    ));
    let mut constants = ConstantInterner::new();
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let null = constants.intern(ConstantValue::Null);
    let bad_tag = constants.intern(ConstantValue::String(b"bad".to_vec()));
    let good_record = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![(Some("value".into()), seven)],
    });
    let good_view = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view_ty,
        data: null,
        count: 0.into(),
        capacity: None,
    });
    let sparse_data = constants.intern(ConstantValue::Aggregate {
        ty: sparse_storage_ty,
        fields: vec![(Some("2".into()), seven)],
    });
    let sparse_view = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view_ty,
        data: sparse_data,
        count: 3.into(),
        capacity: None,
    });
    let element_data = constants.intern(ConstantValue::Aggregate {
        ty: s32,
        fields: vec![(None, seven)],
    });
    let element_view = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view_ty,
        data: element_data,
        count: 1.into(),
        capacity: None,
    });
    let good_record_function = function_with_constant(wrapped_ty, good_record);
    let good_view_function = function_with_constant(wrapped_view_ty, good_view);
    let sparse_view_function = function_with_constant(view_ty, sparse_view);
    let element_view_function = function_with_constant(view_ty, element_view);
    assert!(
        verify_typed(
            &good_record_function,
            &constants,
            &types,
            &aggregates,
            &TargetSpec::linux_x86_64()
        )
        .is_ok()
    );
    assert!(
        verify_typed(
            &good_view_function,
            &constants,
            &types,
            &aggregates,
            &TargetSpec::linux_x86_64()
        )
        .is_ok()
    );
    assert!(
        verify_typed(
            &sparse_view_function,
            &constants,
            &types,
            &aggregates,
            &TargetSpec::linux_x86_64()
        )
        .is_ok()
    );
    assert!(
        verify_typed(
            &element_view_function,
            &constants,
            &types,
            &aggregates,
            &TargetSpec::linux_x86_64()
        )
        .is_ok()
    );
    aggregates.get_mut(union).unwrap().union_tag = Some(jai_semantic_model::UnionTag {
        name: "kind".into(),
        ty: s32,
        default: Some(bad_tag).into(),
        inferred: false,
    });
    aggregates.get_mut(union).unwrap().append_test_field((
        "payload".into(),
        jai_semantic_model::FieldSpec {
            ty: jai_semantic_model::FieldTypeSpec::Known(s32),
            initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
            union_tag: Some(bad_tag).into(),
            layout: jai_semantic_model::AggregateMemberLayout {
                alignment: None,
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            },
            exposure: jai_semantic_model::AggregateMemberExposure::Direct,
        },
        Vec::new(),
    ));
    let union_value = constants.intern(ConstantValue::Aggregate {
        ty: union_ty,
        fields: vec![(Some("payload".into()), seven)],
    });
    let union_function = function_with_constant(union_ty, union_value);
    let errors = verify_typed(
        &union_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("does not match")),
        "errors: {errors:?}"
    );
    let payload_member = aggregates
        .get(union)
        .unwrap()
        .template_fields()
        .unwrap()
        .members()
        .last()
        .unwrap()
        .identity;
    aggregates
        .get_mut(union)
        .unwrap()
        .union_tag
        .as_mut()
        .unwrap()
        .default = Some(seven).into();
    assert!(
        aggregates
            .get_mut(union)
            .unwrap()
            .set_template_field_union_tag(payload_member, Some(seven))
            .unwrap()
    );

    let mut builder = FunctionBuilder::new(SignatureId(12_345), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(union_ty, 8);
    builder
        .append_project_union_member(entry, place, "payload", s32, Some(bad_tag), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let projection_function = builder.finish().unwrap();
    let errors = verify_typed(
        &projection_function,
        &constants,
        &types,
        &aggregates,
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("projection union tag")),
        "errors: {errors:?}"
    );
}

#[test]
fn typed_constant_verifier_requires_exact_null_descriptor_shape() {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let view = types.intern(Type::ArrayView { element });
    let resizable = types.intern(Type::ResizableArray { element });
    let aggregates = AggregateStore::new();
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let pointer = constants.intern(ConstantValue::DataPointer {
        target: "external".into(),
        addend: jai_semantic_model::ByteAddend::zero(),
    });
    let view_count = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data: null,
        count: 1.into(),
        capacity: None,
    });
    let resizable_capacity = constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data: null,
        count: 0.into(),
        capacity: Some(1.into()),
    });
    let resizable_count = constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data: null,
        count: 1.into(),
        capacity: Some(1.into()),
    });
    let view_pointer = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data: pointer,
        count: 17.into(),
        capacity: None,
    });
    let resizable_pointer = constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data: pointer,
        count: 17.into(),
        capacity: Some(19.into()),
    });
    let target = TargetSpec::linux_x86_64();
    for (ty, constant, valid) in [
        (view, view_count, false),
        (resizable, resizable_capacity, false),
        (resizable, resizable_count, false),
        (view, view_pointer, true),
        (resizable, resizable_pointer, true),
    ] {
        let function = function_with_constant(ty, constant);
        assert_eq!(
            verify_typed(&function, &constants, &types, &aggregates, &target).is_ok(),
            valid,
            "descriptor {constant:?}"
        );
    }
}

#[test]
fn relocation_requires_pointer_storage_without_inventing_a_pointee() {
    let mut types = TypeInterner::new();
    let erased = Type::erased_pointer(|ty| types.intern(ty));
    let integer = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let mut constants = ConstantInterner::new();
    let address = constants.intern(ConstantValue::DataPointer {
        target: "backing".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(3.into()),
    });
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let verify = |ty| {
        verify_typed(
            &function_with_constant(ty, address),
            &constants,
            &types,
            &aggregates,
            &target,
        )
    };
    verify(erased).unwrap();
    let errors = verify(integer).unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::Constant {
                reason: VerifyConstantReason::LeafMismatch,
                ..
            })),
        "{errors:?}"
    );
}

#[test]
fn typed_constant_verifier_accepts_canonical_absolute_pointer_addresses() {
    let mut types = TypeInterner::new();
    let void = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::Void));
    let s32 = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let pointer_void = types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let pointer_s32 = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let procedure = types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let aggregates = AggregateStore::new();
    let mut constants = ConstantInterner::new();
    let absolute = constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer_void,
        address: (BigInt::from(1u8) << 64usize) - BigInt::from(1u8),
    });
    let absolute_procedure = constants.intern(ConstantValue::AbsolutePointer {
        ty: procedure,
        address: 1.into(),
    });
    let zero = constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer_void,
        address: 0.into(),
    });
    let out_of_range = constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer_void,
        address: BigInt::from(1u8) << 64usize,
    });
    let wrong_type = constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer_void,
        address: 4096.into(),
    });
    let integer = constants.intern(ConstantValue::Integer((-1).into()));
    let target = TargetSpec::linux_x86_64();

    for (ty, constant, valid) in [
        (pointer_void, absolute, true),
        (procedure, absolute_procedure, true),
        (pointer_void, zero, false),
        (pointer_void, out_of_range, false),
        (pointer_s32, wrong_type, false),
        (pointer_void, integer, false),
    ] {
        let function = function_with_constant(ty, constant);
        assert_eq!(
            verify_typed(&function, &constants, &types, &aggregates, &target).is_ok(),
            valid,
            "constant {constant:?} as type {ty:?}"
        );
    }
}

#[test]
fn existing_hidden_context_does_not_require_its_pending_default() {
    use jai_semantic_model::{AggregateMemberInitializerOccurrence, FieldInitializationSpec};

    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let base = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Base".into(),
        source_fingerprint: 81,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, base);
    let base_ty = types.intern(Type::Aggregate {
        definition: base,
        arguments: Vec::new(),
    });
    let mut pending = jai_semantic_model::test_fixtures::default_field(integer);
    pending.initialization = FieldInitializationSpec::AwaitingOwner(
        AggregateMemberInitializerOccurrence::TokenRange(jai_base::TextRange::new(10, 12)),
    );
    aggregates
        .get_mut(base)
        .unwrap()
        .append_test_field(("pending".into(), pending, Vec::new()));
    let context = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Context".into(),
        source_fingerprint: 82,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, context);
    aggregates.get_mut(context).unwrap().append_test_field((
        "base".into(),
        jai_semantic_model::test_fixtures::default_field(base_ty),
        Vec::new(),
    ));
    let context_ty = types.intern(Type::Aggregate {
        definition: context,
        arguments: Vec::new(),
    });
    let context_ptr = types.intern(Type::Pointer {
        pointee: context_ty,
        typed: true,
    });
    let make = |creates_context: bool| {
        let mut builder = FunctionBuilder::new(SignatureId(1), ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            context_type: Some(context_ptr),
            variadic: false,
            compile_time_only: false,
            calling_convention: ExecutableCallingConvention::Jai,
        });
        builder.set_runtime(false);
        let entry = builder.create_block();
        if creates_context {
            builder
                .append_context_create(entry, context_ptr, None)
                .unwrap();
        }
        builder
            .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        builder.finish().unwrap()
    };
    let pass = make(false);
    let create = make(true);
    let mut constants = ConstantInterner::new();
    let target = TargetSpec::linux_x86_64();
    let env = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    env.validate_function(&pass)
        .expect("an incoming Context does not use defaults");
    let errors = env.validate_function(&create).unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::Context { source, .. }
        if matches!(source.kind, VerifyErrorKind::TypeShape { type_id, reason: VerifyTypeShapeReason::Unresolved, .. } if type_id == base_ty))), "{errors:?}");

    let wrong = constants.intern(ConstantValue::String(b"not an integer".to_vec()));
    aggregates
        .get_mut(base)
        .unwrap()
        .update_test_field("pending", |field| {
            field.initialization = FieldInitializationSpec::DeclaredDefault(wrong);
        });
    let env = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    env.validate_function(&pass)
        .expect("transport does not consume a supplied default");
    assert!(
        env.validate_function(&create).is_err(),
        "an invalid consumed default is rejected"
    );

    let logger = types.intern(Type::Unknown {
        name: "Logger".into(),
    });
    aggregates
        .get_mut(base)
        .unwrap()
        .update_test_field("pending", |field| {
            field.initialization = FieldInitializationSpec::ImplicitDefault;
        });
    aggregates.get_mut(base).unwrap().append_test_field((
        "logger".into(),
        jai_semantic_model::test_fixtures::default_field(logger),
        Vec::new(),
    ));
    let env = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    env.validate_function(&pass)
        .expect("transport requires the nominal reference, not unresolved seed field types");
    let errors = env.validate_function(&create).unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::Context { source, .. }
        if matches!(source.kind, VerifyErrorKind::TypeShape { type_id, reason: VerifyTypeShapeReason::Unresolved, .. } if type_id == logger))), "{errors:?}");

    let missing = AggregateStore::new();
    let env = TypedConstantEnvironment::new(&constants, &types, &missing, &target, None);
    let errors = env.validate_function(&pass).unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::Context { source, .. }
        if matches!(source.kind, VerifyErrorKind::TypeShape { type_id, reason: VerifyTypeShapeReason::AggregateMissing, .. } if type_id == context_ty))), "{errors:?}");
}

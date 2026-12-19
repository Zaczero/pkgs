//! Place projections, stack-place hoisting, typed place layout, and semantic type identity.

use super::*;

#[test]
fn original_value_roots_reject_address_and_write_operations() {
    let ty = TypeId(13);
    let mut builder = FunctionBuilder::new(SignatureId(9198), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let block = builder.create_block();
    let key = GlobalKey::OriginalValue {
        origin: jai_semantic_model::OriginalResultIdentity::fresh().unwrap(),
        slot: 0,
        view: OriginalValueView::Original,
    };
    let place = builder.add_global_place(ty, 8, key, "");
    let value = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.verify().is_ok(), "by-value loads remain valid");
    let operations = [
        ("stack allocation", InstructionKind::AllocStack { place }),
        ("address", InstructionKind::AddressOf { place, to: ty }),
        ("array data", InstructionKind::ArrayData { place }),
        ("fixed array view", InstructionKind::ArrayViewFromPlace {
            place,
            to: ty,
        }),
        ("array slice", InstructionKind::ArrayViewFromArray {
            place,
            offset: value,
            count: value,
            to: ty,
        }),
        ("store", InstructionKind::Store { place, value }),
        (
            "compiler version output",
            InstructionKind::CompileTime(CompileTimeOp::CompilerGetVersionInfo { out_info: place }),
        ),
    ];
    for (name, operation) in operations {
        for original in [false, true] {
            let mut selected = function.clone();
            selected.instructions[0].kind = operation.clone();
            if !original {
                selected.places[place.0 as usize].root = PlaceRoot::Global {
                    key: GlobalKey::new(jai_base::UnitId(37), GlobalDeclarationId(79)),
                    symbol: "ordinary".into(),
                };
            }
            let errors = selected.verify().err().unwrap_or_default();
            assert_eq!(
                errors.iter().any(|error| matches!(
                    error.kind,
                    VerifyErrorKind::OriginalValueNotByValue { place: selected, .. } if selected == place
                )),
                original,
                "{name}: only the original-value root has this restriction: {errors:?}",
            );
        }
    }
}

#[test]
fn typed_place_layout_rejects_member_type_mismatch_with_distinct_aggregates() {
    let mut types = TypeInterner::new();
    let scalar = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let expected_definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Expected".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        expected_definition,
    );
    aggregates
        .get_mut(expected_definition)
        .unwrap()
        .append_test_field((
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(scalar),
            Vec::new(),
        ));
    let expected = types.intern(Type::Aggregate {
        definition: expected_definition,
        arguments: Vec::new(),
    });
    let actual_definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Actual".into(),
        source_fingerprint: 2,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        actual_definition,
    );
    aggregates
        .get_mut(actual_definition)
        .unwrap()
        .append_test_field((
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(scalar),
            Vec::new(),
        ));
    let actual = types.intern(Type::Aggregate {
        definition: actual_definition,
        arguments: Vec::new(),
    });
    let holder_definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Holder".into(),
        source_fingerprint: 3,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        holder_definition,
    );
    aggregates
        .get_mut(holder_definition)
        .unwrap()
        .append_test_field((
            "field".into(),
            jai_semantic_model::test_fixtures::default_field(expected),
            Vec::new(),
        ));
    let holder = types.intern(Type::Aggregate {
        definition: holder_definition,
        arguments: Vec::new(),
    });
    let constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(SignatureId(9199), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let base = builder.add_stack_place(holder, 4);
    let place = builder
        .append_project_member(
            entry,
            base,
            MemberProjection::new("field", actual, 0).layout(4, LayoutFieldRole::Physical {
                overlay_group: None,
            }),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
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
    let error = errors
        .iter()
        .find(|error| {
            matches!(
                &error.kind,
                VerifyErrorKind::Projection {
                    place: reported,
                    kind: VerifyProjectionKind::Member,
                    reason: VerifyProjectionReason::LayoutMismatch,
                    expected_type: Some(expected_type),
                    actual_type: Some(actual_type),
                    ..
                } if *reported == place
                    && *expected_type == expected
                    && *actual_type == actual
            )
        })
        .expect("member layout mismatch");
    assert_eq!(
        error.to_string(),
        "member projection field has target layout offset/size 0/4 but carries 0/4"
    );
}

#[test]
fn typed_place_layout_rejects_tag_type_mismatch_with_distinct_aggregates() {
    let mut types = TypeInterner::new();
    let scalar = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let expected_definition = aggregates.allocate(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Expected_Tag".into(),
        source_fingerprint: 11,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        expected_definition,
    );
    assert!(
        aggregates
            .set_source(
                expected_definition,
                jai_semantic_model::AggregateSourceId::new(11, TextRange::new(0, 1))
            )
            .is_ok()
    );
    aggregates.get_mut(expected_definition).unwrap().underlying = Some(scalar);
    let expected = types.intern(Type::Aggregate {
        definition: expected_definition,
        arguments: Vec::new(),
    });
    let actual_definition = aggregates.allocate(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Actual_Tag".into(),
        source_fingerprint: 12,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        actual_definition,
    );
    assert!(
        aggregates
            .set_source(
                actual_definition,
                jai_semantic_model::AggregateSourceId::new(12, TextRange::new(0, 1))
            )
            .is_ok()
    );
    aggregates.get_mut(actual_definition).unwrap().underlying = Some(scalar);
    let actual = types.intern(Type::Aggregate {
        definition: actual_definition,
        arguments: Vec::new(),
    });
    let union_definition = aggregates.allocate(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Tagged".into(),
        source_fingerprint: 13,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        union_definition,
    );
    aggregates.get_mut(union_definition).unwrap().union_tag = Some(jai_semantic_model::UnionTag {
        name: "tag".into(),
        ty: expected,
        default: None.into(),
        inferred: false,
    });
    aggregates
        .get_mut(union_definition)
        .unwrap()
        .append_test_field((
            "payload".into(),
            jai_semantic_model::test_fixtures::default_field(scalar),
            Vec::new(),
        ));
    let union = types.intern(Type::Aggregate {
        definition: union_definition,
        arguments: Vec::new(),
    });
    let constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(SignatureId(9198), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let base = builder.add_stack_place(union, 4);
    let place = builder
        .append_project_tag_at_with_size(entry, base, "tag", actual, 0, 4, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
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
    let error = errors
        .iter()
        .find(|error| {
            matches!(
                &error.kind,
                VerifyErrorKind::Projection {
                    place: reported,
                    kind: VerifyProjectionKind::Tag,
                    reason: VerifyProjectionReason::LayoutMismatch,
                    expected_type: Some(expected_type),
                    actual_type: Some(actual_type),
                    ..
                } if *reported == place
                    && *expected_type == expected
                    && *actual_type == actual
            )
        })
        .expect("tag layout mismatch");
    assert!(
        error
            .to_string()
            .contains("tag projection tag has target layout")
    );
}

#[test]
fn semantic_type_identity_rejects_distinct_sources_with_same_shape() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let first_definition = aggregates.allocate(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "First".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        first_definition,
    );
    let second_definition = aggregates.allocate(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Second".into(),
        source_fingerprint: 2,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        second_definition,
    );
    assert!(
        aggregates
            .set_source(
                first_definition,
                jai_semantic_model::AggregateSourceId::new(11, TextRange::new(0, 1))
            )
            .is_ok()
    );
    assert!(
        aggregates
            .set_source(
                second_definition,
                jai_semantic_model::AggregateSourceId::new(22, TextRange::new(0, 1))
            )
            .is_ok()
    );
    let first = types.intern(Type::Aggregate {
        definition: first_definition,
        arguments: Vec::new(),
    });
    let second = types.intern(Type::Aggregate {
        definition: second_definition,
        arguments: Vec::new(),
    });
    assert!(
        !same_semantic_type(&types, &aggregates, first, second),
        "same-shaped aggregates with different source identities must remain distinct"
    );
}

#[test]
fn builds_member_and_index_place_projections() {
    let mut builder = FunctionBuilder::new(SignatureId(2), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let base = builder.add_stack_place(TypeId(10), 1);
    let member = builder
        .append_project_member(
            entry,
            base,
            MemberProjection::new("field", TypeId(1), 0),
            None,
        )
        .unwrap();
    let index = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(4), None)
        .unwrap();
    let element = builder
        .append_project_index_at(entry, base, index, TypeId(1), 0, true, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(function.places[member.0 as usize].projections.len(), 1);
    assert_eq!(function.places[element.0 as usize].projections.len(), 1);
}

#[test]
fn typed_index_requires_exact_element_and_stride_including_zero() {
    use jai_semantic_model::PrimitiveType;

    let mut types = TypeInterner::new();
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let string = types.intern(Type::Primitive(PrimitiveType::String));
    let bytes = types.intern(Type::FixedArray {
        element: byte,
        length: 3,
    });
    let empty = types.intern(Type::FixedArray {
        element: void,
        length: 3,
    });
    let view = types.intern(Type::ArrayView { element: void });
    let mut sig = signature();
    sig.parameters = vec![byte];
    sig.returns.clear();
    let mut builder = FunctionBuilder::new(SignatureId(2), sig);
    let entry = builder.create_block();
    let index = builder
        .add_block_parameter(entry, byte, ValueClass::Runtime)
        .unwrap();
    let mut project = |array, element, stride| {
        let base = builder.add_stack_place(array, 1);
        builder
            .append_project_index_at(entry, base, index, element, stride, true, None)
            .unwrap()
    };
    project(empty, void, 0);
    project(bytes, byte, 1);
    project(string, byte, 1);
    let zero = project(bytes, byte, 0);
    let padded = project(empty, void, 1);
    let wrong = project(view, byte, 0);
    let text = project(string, byte, 0);
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let errors = verify_typed(
        &builder.finish().unwrap(),
        &ConstantInterner::new(),
        &types,
        &AggregateStore::new(),
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();
    let failures = errors
        .iter()
        .map(|error| match error.kind {
            VerifyErrorKind::Projection { place, reason, .. } => (place, reason),
            _ => panic!("{error:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(failures, [
        (zero, VerifyProjectionReason::InvalidElementSize),
        (padded, VerifyProjectionReason::InvalidElementSize),
        (wrong, VerifyProjectionReason::LayoutMismatch),
        (text, VerifyProjectionReason::InvalidElementSize),
    ]);
}

#[test]
fn native_stack_slots_keep_their_declaration_site_but_vm_slots_hoist() {
    for runtime in [false, true] {
        let mut builder = FunctionBuilder::new(SignatureId(2), ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        builder.set_runtime(runtime);
        let entry = builder.create_block();
        let body = builder.create_block();
        let place = builder.add_stack_place(TypeId(10), 8);
        builder
            .set_terminator(
                entry,
                Terminator::Branch {
                    target: body,
                    arguments: Vec::new(),
                },
                None,
            )
            .unwrap();
        builder.append_alloc_stack(body, place, None).unwrap();
        builder
            .set_terminator(body, Terminator::Return { values: Vec::new() }, None)
            .unwrap();

        let function = builder.finish().unwrap();
        assert!(
            matches!(function.instructions[0].kind, InstructionKind::AllocStack { place: allocated } if allocated == place)
        );
        let declaration = usize::from(runtime);
        assert_eq!(function.blocks[declaration].instructions, vec![InstId(0)]);
        assert!(function.blocks[1 - declaration].instructions.is_empty());
    }
}

#[test]
fn typed_place_layout_rejects_dereference_pointee_mismatch_with_place_and_types() {
    let mut types = TypeInterner::new();
    let expected = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let actual = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: expected,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let mut builder = FunctionBuilder::new(SignatureId(9200), ExecutableSignature {
        parameters: vec![pointer],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, pointer, ValueClass::Runtime)
        .unwrap();
    let place = builder
        .append_project_dereference(entry, value, actual, 4, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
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
    let error = errors
        .iter()
        .find(|error| {
            matches!(&error.kind, VerifyErrorKind::Projection {
                reason: VerifyProjectionReason::PointeeMismatch,
                ..
            })
        })
        .expect("pointee mismatch");
    assert_eq!(error.function, Some(function.signature));
    match &error.kind {
        VerifyErrorKind::Projection {
            place: reported,
            kind: VerifyProjectionKind::Dereference,
            reason: VerifyProjectionReason::PointeeMismatch,
            expected_type,
            actual_type,
            ..
        } => {
            assert_eq!(*reported, place);
            assert_eq!(*expected_type, Some(expected));
            assert_eq!(*actual_type, Some(actual));
        },
        other => panic!("unexpected kind: {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        format!(
            "dereference projection %{} pointee type disagrees with its pointer (expected Some({expected:?}), got Some({actual:?}))",
            place.0,
        )
    );
    assert_eq!(
        error.identity(),
        jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::JirVerifyProjection
        )
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::count(u64::from(place.0)))
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::operation("expected type"))
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::count(u64::from(expected.0)))
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::operation("actual type"))
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::count(u64::from(actual.0)))
    );
}

#[test]
fn typed_place_layout_rejects_place_alignment_mismatch_with_its_declaration() {
    let mut types = TypeInterner::new();
    let scalar = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let mut builder = FunctionBuilder::new(SignatureId(9204), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(scalar, 4);
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut misaligned = builder.finish().unwrap();
    misaligned.places[place.0 as usize].alignment = 2;
    let errors = verify_typed(&misaligned, &constants, &types, &aggregates, &target).unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::PlaceAlignmentMismatch {
            place: reported,
            expected: 4,
            actual: 2,
        } if reported == place
    )));

    misaligned.places[place.0 as usize].alignment = 4;
    assert!(verify_typed(&misaligned, &constants, &types, &aggregates, &target).is_ok());
}

#[test]
fn typed_place_layout_accepts_declared_under_and_over_alignment() {
    let mut types = TypeInterner::new();
    let scalar = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let mut builder = FunctionBuilder::new(SignatureId(9205), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let under_aligned = builder.add_stack_place(scalar, 2);
    let over_aligned = builder.add_stack_place(scalar, 16);
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(
        verify_typed(&function, &constants, &types, &aggregates, &target).is_ok(),
        "under-aligned place {under_aligned:?} and over-aligned place {over_aligned:?}"
    );
}

#[test]
fn only_single_use_local_results_can_be_consumed_in_place() {
    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let signature = ExecutableSignature {
        parameters: vec![],
        returns: vec![integer, integer, integer],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(SignatureId(1), signature);
    let first = builder.create_block();
    let second = builder.create_block();
    let slot = builder.add_stack_place(integer, 8);
    builder.append_alloc_stack(first, slot, None).unwrap();
    let cross = builder.append_load(first, slot, None).unwrap();
    let twice = builder.append_load(first, slot, None).unwrap();
    builder.append_store(first, slot, twice, None).unwrap();
    builder
        .set_terminator(
            first,
            Terminator::Branch {
                target: second,
                arguments: vec![],
            },
            None,
        )
        .unwrap();
    let local = builder.append_load(second, slot, None).unwrap();
    builder
        .set_terminator(
            second,
            Terminator::Return {
                values: vec![cross, twice, local],
            },
            None,
        )
        .unwrap();
    let uses = builder.finish().unwrap().single_use_local_values();
    assert!(!uses[cross.0 as usize]);
    assert!(!uses[twice.0 as usize]);
    assert!(uses[local.0 as usize]);
}

use jai_jir::MemberProjection;

use super::*;

pub(super) fn differential_case_aggregate() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialPair".into(),
        source_fingerprint: 14014,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![(
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(s32),
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    let mut constants = ConstantInterner::new();
    let value = constants.intern(ConstantValue::Integer(23.into()));
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(140),
        differential_signature(Vec::new(), vec![s32]),
    );
    let entry = builder.create_block();
    let root = builder.add_stack_place(pair_ty, 4);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let member = builder
        .append_project_member(
            entry,
            root,
            jai_jir::MemberProjection::new("value", s32, 0),
            None,
        )
        .unwrap();
    let input = builder.append_constant(entry, s32, value, None).unwrap();
    builder.append_store(entry, member, input, None).unwrap();
    let result = builder.append_load(entry, member, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: "aggregate member storage".into(),
        types,
        constants,
        aggregates,
        functions: vec![("aggregate".into(), function)],
        entry: "aggregate",
        expectation: DifferentialExpectation::Value(23),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_reinterpret_array_to_integer() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let array_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let mut constants = ConstantInterner::new();
    let low = constants.intern(ConstantValue::Integer(0x0302_0100i64.into()));
    let high = constants.intern(ConstantValue::Integer(0x0706_0504i64.into()));
    let array = constants.intern(ConstantValue::Aggregate {
        ty: array_ty,
        fields: vec![(None, low), (None, high)],
    });
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(14140),
        differential_signature(Vec::new(), vec![u64_ty]),
    );
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, array_ty, array, None)
        .unwrap();
    let result = builder
        .append_cast(entry, u64_ty, value, CastKind::Reinterpret, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: "force reinterpret fixed array to integer".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("reinterpret".into(), function)],
        entry: "reinterpret",
        expectation: DifferentialExpectation::Value(0x0706_0504_0302_0100),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_reinterpret_preserves_member_bytes() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let u8_ty = differential_integer_type(&mut types, "u8");
    let u32_ty = differential_integer_type(&mut types, "u32");
    let u64_ty = differential_integer_type(&mut types, "u64");
    let bytes_ty = types.intern(Type::FixedArray {
        element: u8_ty,
        length: 8,
    });
    let mut aggregates = AggregateStore::new();
    let padded = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialPadded".into(),
        source_fingerprint: 14141,
    });
    let padded_ty = types.intern(Type::Aggregate {
        definition: padded,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(padded)
        .unwrap()
        .publish_test_fields(vec![
            (
                "head".into(),
                jai_semantic_model::test_fixtures::default_field(u8_ty),
                Vec::new(),
            ),
            (
                "word".into(),
                jai_semantic_model::test_fixtures::default_field(u32_ty),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, padded);
    let mut constants = ConstantInterner::new();
    let bytes = [0x11u8, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x08]
        .into_iter()
        .map(|byte| constants.intern(ConstantValue::Integer(byte.into())))
        .collect::<Vec<_>>();
    let bytes = constants.intern(ConstantValue::Aggregate {
        ty: bytes_ty,
        fields: bytes.into_iter().map(|constant| (None, constant)).collect(),
    });
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(14141),
        differential_signature(Vec::new(), vec![u64_ty]),
    );
    let entry = builder.create_block();
    let source = builder
        .append_constant(entry, bytes_ty, bytes, None)
        .unwrap();
    let padded_value = builder
        .append_cast(entry, padded_ty, source, CastKind::Reinterpret, None)
        .unwrap();
    let place = builder.add_stack_place(padded_ty, 4);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .append_store(entry, place, padded_value, None)
        .unwrap();
    let head_place = builder
        .append_project_member(entry, place, MemberProjection::new("head", u8_ty, 0), None)
        .unwrap();
    let head = builder.append_load(entry, head_place, None).unwrap();
    let word_place = builder
        .append_project_member(entry, place, MemberProjection::new("word", u32_ty, 4), None)
        .unwrap();
    let word = builder.append_load(entry, word_place, None).unwrap();
    let head = builder
        .append_cast(entry, u64_ty, head, CastKind::Unchecked, None)
        .unwrap();
    let word = builder
        .append_cast(entry, u64_ty, word, CastKind::Unchecked, None)
        .unwrap();
    let shift = constants.intern(ConstantValue::Integer(32i64.into()));
    let shift = builder.append_constant(entry, u64_ty, shift, None).unwrap();
    let head = builder
        .append_binary(
            entry,
            u64_ty,
            head,
            shift,
            BinaryOp::Shl,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            u64_ty,
            head,
            word,
            BinaryOp::Or,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: "force reinterpret preserves aggregate member bytes".into(),
        types,
        constants,
        aggregates,
        functions: vec![("reinterpret_member_bytes".into(), function)],
        entry: "reinterpret_member_bytes",
        expectation: DifferentialExpectation::Value(0x11_0877_6655),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_call() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let value = constants.intern(ConstantValue::Integer(37.into()));
    let callee_signature = jai_jir::SignatureId(142);
    let caller_signature = jai_jir::SignatureId(143);
    let mut callee_builder = FunctionBuilder::new(
        callee_signature,
        differential_signature(Vec::new(), vec![s32]),
    );
    let callee_entry = callee_builder.create_block();
    let callee_value = callee_builder
        .append_constant(callee_entry, s32, value, None)
        .unwrap();
    callee_builder
        .set_terminator(
            callee_entry,
            jai_jir::Terminator::Return {
                values: vec![callee_value],
            },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();
    let mut caller_builder = FunctionBuilder::new(
        caller_signature,
        differential_signature(Vec::new(), vec![s32]),
    );
    caller_builder.register_signature(
        callee_signature,
        differential_signature(Vec::new(), vec![s32]),
    );
    let caller_entry = caller_builder.create_block();
    let result = caller_builder
        .append_call(
            caller_entry,
            jai_jir::Callee::Direct {
                symbol: "callee".into(),
                signature: callee_signature,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller_builder
        .set_terminator(
            caller_entry,
            jai_jir::Terminator::Return { values: result },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    DifferentialCase {
        name: "direct call ABI".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("callee".into(), callee), ("caller".into(), caller)],
        entry: "caller",
        expectation: DifferentialExpectation::Value(37),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_aggregate_abi() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let f32 = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64 = types.intern(Type::Primitive(PrimitiveType::F64));
    let index_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let array_ty = types.intern(Type::FixedArray {
        element: s32,
        length: 4,
    });
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiPair".into(),
        source_fingerprint: 16001,
    });
    let nested = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiNested".into(),
        source_fingerprint: 16002,
    });
    let large = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiLarge".into(),
        source_fingerprint: 16003,
    });
    let exact8 = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiExact8".into(),
        source_fingerprint: 16004,
    });
    let exact16 = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiExact16".into(),
        source_fingerprint: 16005,
    });
    let mixed16 = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiMixed16".into(),
        source_fingerprint: 16006,
    });
    let array_struct = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialAbiArray".into(),
        source_fingerprint: 16007,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    let nested_ty = types.intern(Type::Aggregate {
        definition: nested,
        arguments: Vec::new(),
    });
    let large_ty = types.intern(Type::Aggregate {
        definition: large,
        arguments: Vec::new(),
    });
    let exact8_ty = types.intern(Type::Aggregate {
        definition: exact8,
        arguments: Vec::new(),
    });
    let exact16_ty = types.intern(Type::Aggregate {
        definition: exact16,
        arguments: Vec::new(),
    });
    let mixed16_ty = types.intern(Type::Aggregate {
        definition: mixed16,
        arguments: Vec::new(),
    });
    let array_struct_ty = types.intern(Type::Aggregate {
        definition: array_struct,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![(
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(s32),
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    aggregates
        .get_mut(nested)
        .unwrap()
        .publish_test_fields(vec![(
            "inner".into(),
            jai_semantic_model::test_fixtures::default_field(exact8_ty),
            Vec::new(),
        )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, nested);
    aggregates.get_mut(large).unwrap().publish_test_fields(vec![
        (
            "first".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
        (
            "second".into(),
            jai_semantic_model::test_fixtures::default_field(s64),
            Vec::new(),
        ),
        (
            "third".into(),
            jai_semantic_model::test_fixtures::default_field(s64),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, large);
    aggregates
        .get_mut(exact8)
        .unwrap()
        .publish_test_fields(vec![
            (
                "integer".into(),
                jai_semantic_model::test_fixtures::default_field(s32),
                Vec::new(),
            ),
            (
                "real".into(),
                jai_semantic_model::test_fixtures::default_field(f32),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, exact8);
    aggregates.get_mut(exact16).unwrap().publish_test_fields(
        (0..4)
            .map(|index| {
                (
                    format!("field{index}"),
                    jai_semantic_model::test_fixtures::default_field(s32),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, exact16);
    aggregates
        .get_mut(mixed16)
        .unwrap()
        .publish_test_fields(vec![
            (
                "integer".into(),
                jai_semantic_model::test_fixtures::default_field(s32),
                Vec::new(),
            ),
            (
                "real".into(),
                jai_semantic_model::test_fixtures::default_field(f64),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, mixed16);
    aggregates
        .get_mut(array_struct)
        .unwrap()
        .publish_test_fields(vec![(
            "items".into(),
            jai_semantic_model::test_fixtures::default_field(array_ty),
            Vec::new(),
        )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        array_struct,
    );
    let mut constants = ConstantInterner::new();
    let three = constants.intern(ConstantValue::Integer(3.into()));
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let four = constants.intern(ConstantValue::Integer(4.into()));
    // Whole-value ABI calls require their aggregate arguments to be fully
    // initialized, even when the case later observes only one member.
    let zero_f32 = constants.intern(ConstantValue::Float(jai_semantic_model::FloatLiteral {
        lexeme: "0.0".into(),
        kind: jai_parse::NumberKind::DecimalFloat,
    }));
    let zero_f64 = constants.intern(ConstantValue::Float(jai_semantic_model::FloatLiteral {
        lexeme: "0.0".into(),
        kind: jai_parse::NumberKind::DecimalFloat,
    }));
    let zero_exact8 = constants.intern(ConstantValue::Aggregate {
        ty: exact8_ty,
        fields: vec![
            (Some("integer".into()), zero),
            (Some("real".into()), zero_f32),
        ],
    });
    let zero_nested = constants.intern(ConstantValue::Aggregate {
        ty: nested_ty,
        fields: vec![(Some("inner".into()), zero_exact8)],
    });
    let zero_large = constants.intern(ConstantValue::Aggregate {
        ty: large_ty,
        fields: vec![
            (Some("first".into()), zero),
            (Some("second".into()), zero),
            (Some("third".into()), zero),
        ],
    });
    let zero_exact16 = constants.intern(ConstantValue::Aggregate {
        ty: exact16_ty,
        fields: (0..4)
            .map(|index| (Some(format!("field{index}")), zero))
            .collect(),
    });
    let zero_mixed16 = constants.intern(ConstantValue::Aggregate {
        ty: mixed16_ty,
        fields: vec![
            (Some("integer".into()), zero),
            (Some("real".into()), zero_f64),
        ],
    });
    let zero_array = constants.intern(ConstantValue::Aggregate {
        ty: array_ty,
        fields: (0..4).map(|_| (None, zero)).collect(),
    });
    let zero_array_struct = constants.intern(ConstantValue::Aggregate {
        ty: array_struct_ty,
        fields: vec![(Some("items".into()), zero_array)],
    });
    let pair_signature = ExecutableSignature {
        parameters: vec![pair_ty],
        returns: vec![pair_ty],
        ..differential_signature(Vec::new(), Vec::new())
    };
    let mut pair_builder = FunctionBuilder::new(jai_jir::SignatureId(180), pair_signature.clone());
    let pair_entry = pair_builder.create_block();
    let pair_parameter = pair_builder
        .add_block_parameter(pair_entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    pair_builder
        .set_terminator(
            pair_entry,
            Terminator::Return {
                values: vec![pair_parameter],
            },
            None,
        )
        .unwrap();
    let pair_function = pair_builder.finish().unwrap();
    let nested_signature = ExecutableSignature {
        parameters: vec![nested_ty],
        returns: vec![nested_ty],
        ..differential_signature(Vec::new(), Vec::new())
    };
    let mut nested_builder =
        FunctionBuilder::new(jai_jir::SignatureId(181), nested_signature.clone());
    let nested_entry = nested_builder.create_block();
    let nested_parameter = nested_builder
        .add_block_parameter(nested_entry, nested_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    nested_builder
        .set_terminator(
            nested_entry,
            Terminator::Return {
                values: vec![nested_parameter],
            },
            None,
        )
        .unwrap();
    let nested_function = nested_builder.finish().unwrap();
    let large_signature = ExecutableSignature {
        parameters: vec![large_ty],
        returns: vec![large_ty],
        ..differential_signature(Vec::new(), Vec::new())
    };
    let mut large_builder =
        FunctionBuilder::new(jai_jir::SignatureId(182), large_signature.clone());
    let large_entry = large_builder.create_block();
    let large_parameter = large_builder
        .add_block_parameter(large_entry, large_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    large_builder
        .set_terminator(
            large_entry,
            Terminator::Return {
                values: vec![large_parameter],
            },
            None,
        )
        .unwrap();
    let large_function = large_builder.finish().unwrap();
    macro_rules! identity_function {
        ($id:expr, $ty:expr, $sig:ident, $name:ident) => {{
            let $sig = ExecutableSignature {
                parameters: vec![$ty],
                returns: vec![$ty],
                ..differential_signature(Vec::new(), Vec::new())
            };
            let mut builder = FunctionBuilder::new(jai_jir::SignatureId($id), $sig.clone());
            let entry = builder.create_block();
            let parameter = builder
                .add_block_parameter(entry, $ty, jai_jir::ValueClass::Runtime)
                .unwrap();
            builder
                .set_terminator(
                    entry,
                    Terminator::Return {
                        values: vec![parameter],
                    },
                    None,
                )
                .unwrap();
            let $name = builder.finish().unwrap();
            ($sig, $name)
        }};
    }
    let (exact8_signature, exact8_function) =
        identity_function!(184, exact8_ty, exact8_signature, exact8_function);
    let (exact16_signature, exact16_function) =
        identity_function!(185, exact16_ty, exact16_signature, exact16_function);
    let (mixed16_signature, mixed16_function) =
        identity_function!(186, mixed16_ty, mixed16_signature, mixed16_function);
    let (array_signature, array_function) =
        identity_function!(187, array_struct_ty, array_signature, array_function);
    let caller_signature = differential_signature(Vec::new(), vec![s32]);
    let mut caller_builder = FunctionBuilder::new(jai_jir::SignatureId(183), caller_signature);
    caller_builder.register_signature(jai_jir::SignatureId(180), pair_signature);
    caller_builder.register_signature(jai_jir::SignatureId(181), nested_signature);
    caller_builder.register_signature(jai_jir::SignatureId(182), large_signature);
    caller_builder.register_signature(jai_jir::SignatureId(184), exact8_signature.clone());
    caller_builder.register_signature(jai_jir::SignatureId(185), exact16_signature.clone());
    caller_builder.register_signature(jai_jir::SignatureId(186), mixed16_signature.clone());
    caller_builder.register_signature(jai_jir::SignatureId(187), array_signature.clone());
    let entry = caller_builder.create_block();
    let pair_place = caller_builder.add_stack_place(pair_ty, 4);
    caller_builder
        .append_alloc_stack(entry, pair_place, None)
        .unwrap();
    let pair_member = caller_builder
        .append_project_member(
            entry,
            pair_place,
            jai_jir::MemberProjection::new("value", s32, 0),
            None,
        )
        .unwrap();
    let value = caller_builder
        .append_constant(entry, s32, three, None)
        .unwrap();
    caller_builder
        .append_store(entry, pair_member, value, None)
        .unwrap();
    let pair_argument = caller_builder.append_load(entry, pair_place, None).unwrap();
    let pair_result = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "abi_pair".into(),
                signature: jai_jir::SignatureId(180),
            },
            vec![pair_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .pop()
        .unwrap();
    caller_builder
        .append_store(entry, pair_place, pair_result, None)
        .unwrap();
    let nested_place = caller_builder.add_stack_place(nested_ty, 8);
    caller_builder
        .append_alloc_stack(entry, nested_place, None)
        .unwrap();
    let nested_initial = caller_builder
        .append_constant(entry, nested_ty, zero_nested, None)
        .unwrap();
    caller_builder
        .append_store(entry, nested_place, nested_initial, None)
        .unwrap();
    let inner = caller_builder
        .append_project_member(
            entry,
            nested_place,
            jai_jir::MemberProjection::new("inner", exact8_ty, 0),
            None,
        )
        .unwrap();
    let inner_integer = caller_builder
        .append_project_member(
            entry,
            inner,
            jai_jir::MemberProjection::new("integer", s32, 0),
            None,
        )
        .unwrap();
    let nested_value = caller_builder
        .append_constant(entry, s32, three, None)
        .unwrap();
    caller_builder
        .append_store(entry, inner_integer, nested_value, None)
        .unwrap();
    let nested_argument = caller_builder
        .append_load(entry, nested_place, None)
        .unwrap();
    let nested_result = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "abi_nested".into(),
                signature: jai_jir::SignatureId(181),
            },
            vec![nested_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .pop()
        .unwrap();
    caller_builder
        .append_store(entry, nested_place, nested_result, None)
        .unwrap();
    let result_inner = caller_builder
        .append_project_member(
            entry,
            nested_place,
            jai_jir::MemberProjection::new("inner", exact8_ty, 0),
            None,
        )
        .unwrap();
    let result_member = caller_builder
        .append_project_member(
            entry,
            result_inner,
            jai_jir::MemberProjection::new("integer", s32, 0),
            None,
        )
        .unwrap();
    let mut result = caller_builder
        .append_load(entry, result_member, None)
        .unwrap();

    macro_rules! call_and_add_member {
        (
            $ty:expr,
            $signature:expr,
            $symbol:expr,
            $member:expr,
            $member_ty:expr,
            $value:expr,
            $alignment:expr,
            $initial:expr
        ) => {{
            let place = caller_builder.add_stack_place($ty, $alignment);
            caller_builder
                .append_alloc_stack(entry, place, None)
                .unwrap();
            let initial = caller_builder
                .append_constant(entry, $ty, $initial, None)
                .unwrap();
            caller_builder
                .append_store(entry, place, initial, None)
                .unwrap();
            let member = caller_builder
                .append_project_member(
                    entry,
                    place,
                    jai_jir::MemberProjection::new($member, $member_ty, 0),
                    None,
                )
                .unwrap();
            let value = caller_builder
                .append_constant(entry, $member_ty, $value, None)
                .unwrap();
            caller_builder
                .append_store(entry, member, value, None)
                .unwrap();
            let argument = caller_builder.append_load(entry, place, None).unwrap();
            let returned = caller_builder
                .append_call(
                    entry,
                    Callee::Direct {
                        symbol: $symbol.into(),
                        signature: $signature,
                    },
                    vec![argument],
                    None,
                    jai_base::Inlining::Automatic,
                )
                .unwrap()
                .pop()
                .unwrap();
            caller_builder
                .append_store(entry, place, returned, None)
                .unwrap();
            let member = caller_builder
                .append_project_member(
                    entry,
                    place,
                    jai_jir::MemberProjection::new($member, $member_ty, 0),
                    None,
                )
                .unwrap();
            let value = caller_builder.append_load(entry, member, None).unwrap();
            result = caller_builder
                .append_binary(
                    entry,
                    s32,
                    result,
                    value,
                    BinaryOp::Add,
                    OverflowMode::Checked,
                    None,
                )
                .unwrap();
        }};
    }
    call_and_add_member!(
        large_ty,
        jai_jir::SignatureId(182),
        "abi_large",
        "first",
        s32,
        three,
        8,
        zero_large
    );
    call_and_add_member!(
        exact8_ty,
        jai_jir::SignatureId(184),
        "abi_exact8",
        "integer",
        s32,
        three,
        4,
        zero_exact8
    );
    call_and_add_member!(
        exact16_ty,
        jai_jir::SignatureId(185),
        "abi_exact16",
        "field0",
        s32,
        three,
        4,
        zero_exact16
    );
    call_and_add_member!(
        mixed16_ty,
        jai_jir::SignatureId(186),
        "abi_mixed16",
        "integer",
        s32,
        three,
        8,
        zero_mixed16
    );

    let array_place = caller_builder.add_stack_place(array_struct_ty, 4);
    caller_builder
        .append_alloc_stack(entry, array_place, None)
        .unwrap();
    let array_initial = caller_builder
        .append_constant(entry, array_struct_ty, zero_array_struct, None)
        .unwrap();
    caller_builder
        .append_store(entry, array_place, array_initial, None)
        .unwrap();
    let items = caller_builder
        .append_project_member(
            entry,
            array_place,
            jai_jir::MemberProjection::new("items", array_ty, 0),
            None,
        )
        .unwrap();
    let index = caller_builder
        .append_constant(entry, index_ty, zero, None)
        .unwrap();
    let item = caller_builder
        .append_project_index_at(entry, items, index, s32, 4, true, None)
        .unwrap();
    let value = caller_builder
        .append_constant(entry, s32, four, None)
        .unwrap();
    caller_builder
        .append_store(entry, item, value, None)
        .unwrap();
    let argument = caller_builder
        .append_load(entry, array_place, None)
        .unwrap();
    let returned = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "abi_array".into(),
                signature: jai_jir::SignatureId(187),
            },
            vec![argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .pop()
        .unwrap();
    caller_builder
        .append_store(entry, array_place, returned, None)
        .unwrap();
    let items = caller_builder
        .append_project_member(
            entry,
            array_place,
            jai_jir::MemberProjection::new("items", array_ty, 0),
            None,
        )
        .unwrap();
    let index = caller_builder
        .append_constant(entry, index_ty, zero, None)
        .unwrap();
    let item = caller_builder
        .append_project_index_at(entry, items, index, s32, 4, true, None)
        .unwrap();
    let value = caller_builder.append_load(entry, item, None).unwrap();
    result = caller_builder
        .append_binary(
            entry,
            s32,
            result,
            value,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();

    caller_builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    DifferentialCase {
        name: "aggregate ABI matrix".into(),
        types,
        constants,
        aggregates,
        functions: vec![
            ("abi_pair".into(), pair_function),
            ("abi_nested".into(), nested_function),
            ("abi_large".into(), large_function),
            ("abi_exact8".into(), exact8_function),
            ("abi_exact16".into(), exact16_function),
            ("abi_mixed16".into(), mixed16_function),
            ("abi_array".into(), array_function),
            ("abi_caller".into(), caller),
        ],
        entry: "abi_caller",
        expectation: DifferentialExpectation::Value(19),
        data_image: None,
        storage: None,
    }
}

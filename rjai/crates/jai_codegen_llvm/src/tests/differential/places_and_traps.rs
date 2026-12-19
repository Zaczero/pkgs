use super::*;

pub(super) fn differential_case_pointer() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let value = constants.intern(ConstantValue::Integer(31.into()));
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(141),
        differential_signature(Vec::new(), vec![s32]),
    );
    let entry = builder.create_block();
    let root = builder.add_stack_place(s32, 4);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, root, None)
        .unwrap();
    let dereferenced = builder
        .append_project_dereference(entry, address, s32, 4, None)
        .unwrap();
    let input = builder.append_constant(entry, s32, value, None).unwrap();
    builder
        .append_store(entry, dereferenced, input, None)
        .unwrap();
    let result = builder.append_load(entry, dereferenced, None).unwrap();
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
        name: "pointer dereference".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("pointer".into(), function)],
        entry: "pointer",
        expectation: DifferentialExpectation::Value(31),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_failure() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let mut constants = ConstantInterner::new();
    let false_value = constants.intern(ConstantValue::Bool(false));
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(144),
        differential_signature(Vec::new(), Vec::new()),
    );
    let entry = builder.create_block();
    let condition = builder
        .append_constant(entry, bool_ty, false_value, None)
        .unwrap();
    builder
        .append_check(entry, CheckKind::Assert, condition, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: "assertion failure".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("failure".into(), function)],
        entry: "failure",
        expectation: DifferentialExpectation::Trap,
        data_image: None,
        storage: None,
    }
}

#[test]
fn assertion_failure_writes_diagnostic_before_trapping() {
    let case = differential_case_failure();
    let (name, function) = &case.functions[0];
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(
        &case.types,
        &case.constants,
        &case.aggregates,
        &target,
    );
    let ir = emitter
        .emit_module(&[(name, function), ("other", function)])
        .unwrap();
    assert_eq!(ir.matches("Assertion failed: assertion\\0A").count(), 1);
    assert!(ir.contains("@__jai_assert_message = private unnamed_addr constant"));
    assert!(ir.contains("i64 2, ptr @__jai_assert_message"));
    assert!(ir.contains("call void @llvm.trap()"));
}

pub(super) fn differential_case_array_oob(
    name: &'static str,
    array_kind: &'static str,
    index: i64,
) -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let index_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let array_ty = match array_kind {
        "array" => types.intern(Type::FixedArray {
            element: s32,
            length: 2,
        }),
        "view" => types.intern(Type::ArrayView { element: s32 }),
        "resizable" => types.intern(Type::ResizableArray { element: s32 }),
        _ => panic!("unknown differential array kind {array_kind}"),
    };
    let symbol = match array_kind {
        "array" => "array_root",
        "view" => "view_root",
        "resizable" => "resizable_root",
        _ => unreachable!(),
    };
    let mut constants = ConstantInterner::new();
    let index_constant = constants.intern(ConstantValue::Integer(index.into()));
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(if index < 0 { 160 } else { 161 }),
        differential_signature(Vec::new(), vec![s32]),
    );
    let entry = builder.create_block();
    let place = builder.add_data_image_place(
        array_ty,
        8,
        jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(5)),
        symbol,
    );
    let index = builder
        .append_constant(entry, index_ty, index_constant, None)
        .unwrap();
    let element = builder
        .append_project_index_at(entry, place, index, s32, 4, true, None)
        .unwrap();
    let value = builder.append_load(entry, element, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let values_ty = types.intern(Type::FixedArray {
        element: s32,
        length: 2,
    });
    let image_aggregates = AggregateStore::new();
    let mut image_builder =
        jai_vm::DataImageBuilder::new(&types, &image_aggregates, *differential_target().semantic());
    image_builder
        .add_root(
            "values",
            values_ty,
            jai_vm::Value::Aggregate(jai_vm::AggregateValue {
                ty: values_ty,
                fields: BTreeMap::from([
                    (
                        jai_vm::AggregateKey::Index(0),
                        jai_vm::Value::Integer(41.into()),
                    ),
                    (
                        jai_vm::AggregateKey::Index(1),
                        jai_vm::Value::Integer(42.into()),
                    ),
                ]),
            }),
        )
        .unwrap();
    if array_kind == "array" {
        image_builder
            .add_root(
                symbol,
                array_ty,
                jai_vm::Value::Aggregate(jai_vm::AggregateValue {
                    ty: values_ty,
                    fields: BTreeMap::from([
                        (
                            jai_vm::AggregateKey::Index(0),
                            jai_vm::Value::Integer(41.into()),
                        ),
                        (
                            jai_vm::AggregateKey::Index(1),
                            jai_vm::Value::Integer(42.into()),
                        ),
                    ]),
                }),
            )
            .unwrap();
    } else {
        let data = jai_vm::Value::DataPointer {
            target: "values".into(),
            addend: jai_semantic_model::ByteAddend::zero(),
        };
        let descriptor = jai_vm::Value::ArrayDescriptor {
            ty: array_ty,
            data: Box::new(data),
            count: 2.into(),
            capacity: (array_kind == "resizable").then_some(2.into()),
            allocator: None,
            backing_tail: None,
        };
        image_builder
            .add_root(symbol, array_ty, descriptor)
            .unwrap();
    }
    let image = image_builder.build().unwrap();
    let function_name = match array_kind {
        "array" => "array_index",
        "view" => "view_index",
        "resizable" => "resizable_index",
        _ => unreachable!(),
    };
    DifferentialCase {
        name: name.into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![(function_name.into(), function)],
        entry: function_name,
        expectation: DifferentialExpectation::Trap,
        data_image: Some(image),
        storage: None,
    }
}

pub(super) fn differential_case_pointer_aliases() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = differential_integer_type(&mut types, "s32");
    let s64 = differential_integer_type(&mut types, "s64");
    let index_ty = differential_integer_type(&mut types, "s64");
    let values_ty = types.intern(Type::FixedArray {
        element: s32,
        length: 2,
    });
    let pointer_ty = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let pointer_pointer_ty = types.intern(Type::Pointer {
        pointee: pointer_ty,
        typed: true,
    });
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "DifferentialPointerPair".into(),
        source_fingerprint: 3012,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![(
        "values".into(),
        jai_semantic_model::test_fixtures::default_field(values_ty),
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    let mut constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(3012),
        differential_signature(Vec::new(), vec![s64]),
    );
    let entry = builder.create_block();
    let root = builder.add_stack_place(pair_ty, 4);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let values = builder
        .append_project_member(
            entry,
            root,
            jai_jir::MemberProjection::new("values", values_ty, 0),
            None,
        )
        .unwrap();
    let index = differential_integer_constant(&mut builder, &mut constants, entry, index_ty, 1);
    let element = builder
        .append_project_index_at(entry, values, index, s32, 4, true, None)
        .unwrap();
    let pointer = builder
        .append_address_of(entry, pointer_ty, element, None)
        .unwrap();

    let seven = differential_integer_constant(&mut builder, &mut constants, entry, s32, 7);
    let pointee = builder
        .append_project_dereference(entry, pointer, s32, 4, None)
        .unwrap();
    builder.append_store(entry, pointee, seven, None).unwrap();
    let pointer_slot = builder.add_stack_place(pointer_ty, 8);
    builder
        .append_alloc_stack(entry, pointer_slot, None)
        .unwrap();
    builder
        .append_store(entry, pointer_slot, pointer, None)
        .unwrap();
    let pointer_to_pointer = builder
        .append_address_of(entry, pointer_pointer_ty, pointer_slot, None)
        .unwrap();
    let pointer_place = builder
        .append_project_dereference(entry, pointer_to_pointer, pointer_ty, 8, None)
        .unwrap();
    let loaded_pointer = builder.append_load(entry, pointer_place, None).unwrap();
    let nested_pointee = builder
        .append_project_dereference(entry, loaded_pointer, s32, 4, None)
        .unwrap();
    let two = differential_integer_constant(&mut builder, &mut constants, entry, s32, 2);
    let current = builder.append_load(entry, nested_pointee, None).unwrap();
    let nested_value = builder
        .append_binary(
            entry,
            s32,
            current,
            two,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .append_store(entry, nested_pointee, nested_value, None)
        .unwrap();
    let nested_result = builder.append_load(entry, element, None).unwrap();

    let storage_root = builder.add_data_image_place(
        s32,
        4,
        jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(6)),
        "storage",
    );
    let storage_pointer = builder
        .append_address_of(entry, pointer_ty, storage_root, None)
        .unwrap();
    let storage_pointee = builder
        .append_project_dereference(entry, storage_pointer, s32, 4, None)
        .unwrap();
    let alias_a = builder
        .append_project_dereference(entry, storage_pointer, s32, 4, None)
        .unwrap();
    let alias_b = builder
        .append_project_dereference(entry, storage_pointer, s32, 4, None)
        .unwrap();
    let seven = differential_integer_constant(&mut builder, &mut constants, entry, s32, 7);
    builder.append_store(entry, alias_a, seven, None).unwrap();
    let alias_current = builder.append_load(entry, alias_b, None).unwrap();
    let alias_value = builder
        .append_binary(
            entry,
            s32,
            alias_current,
            two,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .append_store(entry, alias_b, alias_value, None)
        .unwrap();
    let alias_result = builder.append_load(entry, storage_root, None).unwrap();

    let seven = differential_integer_constant(&mut builder, &mut constants, entry, s32, 7);
    builder
        .append_store(entry, storage_pointee, seven, None)
        .unwrap();
    let copy_place = builder.add_stack_place(s32, 4);
    builder.append_alloc_stack(entry, copy_place, None).unwrap();
    let copied = builder.append_load(entry, storage_pointee, None).unwrap();
    builder
        .append_store(entry, copy_place, copied, None)
        .unwrap();
    let twenty = differential_integer_constant(&mut builder, &mut constants, entry, s32, 20);
    builder
        .append_store(entry, copy_place, twenty, None)
        .unwrap();
    let original_result = builder.append_load(entry, storage_root, None).unwrap();

    let nested_result = differential_as_s64(&mut builder, entry, s64, s32, nested_result);
    let alias_result = differential_as_s64(&mut builder, entry, s64, s32, alias_result);
    let original_result = differential_as_s64(&mut builder, entry, s64, s32, original_result);
    let hundred = differential_integer_constant(&mut builder, &mut constants, entry, s64, 100);
    let ten = differential_integer_constant(&mut builder, &mut constants, entry, s64, 10);
    let nested_result = builder
        .append_binary(
            entry,
            s64,
            nested_result,
            hundred,
            BinaryOp::Mul,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let alias_result = builder
        .append_binary(
            entry,
            s64,
            alias_result,
            ten,
            BinaryOp::Mul,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            s64,
            nested_result,
            alias_result,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            s64,
            result,
            original_result,
            BinaryOp::Add,
            OverflowMode::Checked,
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
    let image = DataImage {
        bytes: vec![0; 16],
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "storage".into(),
            ty: s32,
            offset: 0,
        }],
        allocations: vec![
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "storage".into(),
                offset: 0,
                size: 4,
                align: 4,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "anchor".into(),
                offset: 8,
                size: 8,
                align: 8,
            },
        ],
        relocations: vec![jai_semantic_model::DataImageRelocation {
            offset: 8,
            target: jai_semantic_model::DataImageRelocationTarget::Allocation("storage".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        }],
    };
    DifferentialCase {
        name: "nested pointer places and aliases".into(),
        types,
        constants,
        aggregates,
        functions: vec![("pointer_aliases".into(), function)],
        entry: "pointer_aliases",
        expectation: DifferentialExpectation::Value(997),
        data_image: Some(image),
        storage: Some(DifferentialStorageExpectation {
            symbol: "storage",
            bytes: vec![7, 0, 0, 0],
        }),
    }
}

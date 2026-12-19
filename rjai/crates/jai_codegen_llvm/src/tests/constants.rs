use super::*;

#[test]
fn target_type_handles_resolve_only_demanded_type_info_backing() {
    let target = jai_semantic_model::FrozenTarget::with_layout(
        jai_semantic_model::TargetSpec::linux_x86_64(),
    );
    let semantic_owner = jai_semantic_model::SemanticStoreOwner::new();
    let void = semantic_owner
        .types()
        .find(&jai_semantic_model::Type::Primitive(
            jai_semantic_model::PrimitiveType::Void,
        ))
        .expect("void");
    let extra = semantic_owner
        .types_mut()
        .intern(jai_semantic_model::Type::Pointer {
            pointee: void,
            typed: true,
        });
    let metadata_owner = jai_semantic_model::MetadataOwnerId(101);
    let mut type_infos = jai_semantic_model::TypeInfoStore::new();
    type_infos.set_metadata_owner(metadata_owner);
    let extra_info = {
        let mut construction = semantic_owner.construction();
        type_infos
            .type_info(&mut construction, extra, &target)
            .expect("extra TypeInfo")
    };
    let type_info_constant = semantic_owner
        .constants_mut()
        .intern(ConstantValue::TypeInfo {
            owner: metadata_owner,
            id: extra_info,
        });
    let mut function_builder =
        FunctionBuilder::new(jai_jir::SignatureId(101), ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = function_builder.create_block();
    function_builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .expect("return terminator");
    let function = function_builder.finish().expect("function");
    let stores = semantic_owner.snapshot();
    let image = jai_jir::FrozenSemanticImage::from_function(
        stores.clone(),
        *target.semantic(),
        metadata_owner,
        [(metadata_owner, type_infos.clone().into())],
        std::iter::empty(),
        &function,
    )
    .expect("frozen image");
    let data_image = jai_semantic_model::DataImage {
        bytes: Vec::new(),
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "__jai_type_info_0".into(),
            ty: void,
            offset: 0,
        }],
        allocations: Vec::new(),
        relocations: Vec::new(),
    };
    let emitter_target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
    let emitter = LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &emitter_target,
    )
    .with_type_infos(&type_infos)
    .with_frozen_image(&image)
    .with_data_image(&data_image);
    assert!(matches!(
        emitter.resolve_type_handle_symbol(extra),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == extra
                && message.contains("pointer to")
                && message.contains("not demanded by the frozen image")
    ));
    assert!(matches!(
        native_initializer(&emitter, type_info_constant, extra, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == extra
                && message.contains("pointer to")
                && message.contains("not present under its typed identity")
    ));
    let store_only_target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
    let store_only_emitter = LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &store_only_target,
    )
    .with_type_infos(&type_infos)
    .with_data_image(&data_image);
    assert!(matches!(
        native_initializer(&store_only_emitter, type_info_constant, extra, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == extra
                && message.contains("pointer to")
                && message.contains("requires a frozen semantic image")
    ));

    let mut stores = stores.builder();
    for name in ["Type_Info", "Type_Info_Pointer"] {
        let definition = stores.aggregates.declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 0,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        stores
            .aggregates
            .get_mut(definition)
            .unwrap()
            .source_complete = true;
        stores.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
    }
    let mut selected_type_infos = jai_semantic_model::TypeInfoStore::new();
    selected_type_infos.set_metadata_owner(metadata_owner);
    let extra_info = selected_type_infos
        .type_info(&mut stores.construction(), extra, &target)
        .unwrap();
    let type_ty = stores.types.intern(Type::Primitive(PrimitiveType::Type));
    let type_constant = stores.constants.intern(ConstantValue::Type(extra));
    let descriptor = stores.constants.intern(ConstantValue::TypeInfo {
        owner: metadata_owner,
        id: extra_info,
    });
    let mut builder = FunctionBuilder::new(
        function.signature,
        function.signatures[&function.signature].clone(),
    );
    let entry = builder.create_block();
    builder
        .append_constant(entry, type_ty, type_constant, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let image = jai_jir::FrozenSemanticImage::from_function_with_roots(
        stores.finish(),
        *target.semantic(),
        metadata_owner,
        [(metadata_owner, selected_type_infos.into())],
        [],
        jai_jir::FrozenSemanticRoots::default()
            .with_native_functions()
            .with_native_constants([descriptor]),
        &function,
    )
    .expect("target function retains its Type_Info");
    assert_eq!(
        image.type_info_id_for_type(metadata_owner, extra),
        Some(extra_info)
    );
    let mut data_image = data_image;
    let symbol = format!("__jai_type_info_{}", extra_info.interned_index().unwrap());
    data_image.roots[0].symbol.clone_from(&symbol);
    let emitter = LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &emitter_target,
    )
    .with_frozen_image(&image)
    .with_data_image(&data_image);
    assert_eq!(
        native_initializer(&emitter, type_constant, type_ty, false)
            .map(|(_, value)| value)
            .unwrap(),
        format!("@{symbol}")
    );
    assert_eq!(
        emitter
            .type_info_constant_root(metadata_owner, extra_info, type_ty)
            .unwrap(),
        symbol
    );
    assert!(
        emitter
            .type_info_constant_root(
                jai_semantic_model::MetadataOwnerId(102),
                extra_info,
                type_ty
            )
            .is_err()
    );
    assert!(
        emitter
            .type_info_constant_root(
                metadata_owner,
                TypeInfoId::PublishedImage(extra_info.payload()),
                type_ty
            )
            .is_err()
    );
    assert_eq!(
        emitter.boxed_type_info_root(descriptor, extra).unwrap(),
        symbol
    );
    assert!(emitter.boxed_type_info_root(descriptor, type_ty).is_err());
    assert!(emitter.boxed_type_info_root(type_constant, extra).is_err());
    let mut missing = data_image.clone();
    missing.roots[0].symbol = format!("__jai_type_info_0{}", extra_info.payload());
    let unbacked = emitter.with_data_image(&missing);
    assert!(
        matches!(unbacked.boxed_type_info_root(descriptor, extra), Err(CodegenError::UnsupportedType { message, .. }) if message.contains("missing from the native data image"))
    );
    let different = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxArm64);
    let wrong = LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &different,
    )
    .with_frozen_image(&image)
    .with_data_image(&data_image);
    assert!(
        matches!(wrong.emit_module(&[("wrong_target",&function)]),Err(CodegenError::InvalidFunction(message)) if message.contains("another LLVM target"))
    );
    assert!(
        wrong
            .type_info_constant_root(metadata_owner, extra_info, extra)
            .is_err()
    );
}

#[test]
fn llvm_rejects_malformed_array_data_before_emission() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let byte_pointer = types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let array = types.intern(Type::FixedArray {
        element: int,
        length: 1,
    });
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(906), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(array, 8);
    builder
        .append_array_data(entry, byte_pointer, place, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let result = emitter.emit_module(&[("malformed_array_data", &function)]);
    assert!(matches!(
        result,
        Err(CodegenError::TypedConstantVerification { function, errors })
            if function == "malformed_array_data"
                && errors.iter().any(|error| matches!(
                    &error.kind,
                    jai_jir::VerifyErrorKind::Descriptor {
                        operation: jai_jir::VerifyDescriptorOperation::ArrayDataResult,
                        expected: Some(expected),
                        actual: Some(actual),
                        ..
                    } if *expected == int && *actual == byte_pointer
                ))
    ));
}

#[test]
fn emits_exact_hex_float_bit_pattern_constants() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let mut constants = ConstantInterner::new();
    let (constant, diagnostics) =
        jai_semantic_model::parse_constant(b"0h7fbf_ffff", &mut constants);
    assert!(diagnostics.is_empty());
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![f32_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(2), signature);
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, f32_ty, constant, None)
        .unwrap();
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("main", &function)])
    .unwrap();
    // LLVM 23 prints the sign, signaling bit and payload explicitly rather
    // than spelling the exact f32 as a hexadecimal double.
    assert!(
        ir.contains("store float 0x7FF7FFFFE0000000,")
            || ir.contains("store float +snan(0x3FFFFF),"),
        "IR: {ir}"
    );
}

/// Empty fixed array (`T.[]` → `[0]T`): `.data` is null, not a GEP of
/// zero-length storage; a zero count has a null data pointer.
#[test]
fn empty_fixed_array_data_lowers_to_null_pointer() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let empty_ty = types.intern(Type::FixedArray {
        element: u8_ty,
        length: 0,
    });
    let ptr_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![ptr_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9201), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(empty_ty, 1);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let data = builder
        .append_array_data(entry, ptr_ty, place, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![data] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("empty_fixed_data", &function)])
    .unwrap();
    assert!(
        ir.contains("store ptr null, ptr %0"),
        "empty fixed .data must be null, IR:\n{ir}"
    );
    assert!(
        !ir.contains("getelementptr [0 x"),
        "must not GEP zero-length storage, IR:\n{ir}"
    );
}

/// Empty ArrayDescriptor (Null data) is the NewArray seed: lower to
/// `store ptr null` rather than refuse "does not contain a data pointer".
#[test]
fn lowers_empty_array_descriptor_constant_to_null_data_pointer() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let array_ty = types.intern(Type::ResizableArray { element: u8_ty });
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let empty = constants.intern(ConstantValue::ArrayDescriptor {
        ty: array_ty,
        data: null,
        count: 0.into(),
        capacity: Some(0.into()),
    });
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    // Return a scalar so aggregate ABI is not required; the empty descriptor
    // is still materialised as a Constant instruction (the NewArray seed).
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9200), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(array_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let value = builder
        .append_constant(entry, array_ty, empty, None)
        .unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let ret = builder.append_constant(entry, s32, zero, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![ret] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("empty_descriptor", &function)])
    .unwrap();
    assert!(
        ir.contains("store { i64, ptr, i64, { ptr, ptr } } zeroinitializer,"),
        "descriptor count, capacity, data and allocator must all be zero: {ir}"
    );
    assert!(!ir.contains("does not contain a data pointer"), "IR:\n{ir}");
}

#[test]
fn data_pointer_byte_addend_is_shared_by_scalar_and_runtime_descriptor_constants() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = Type::erased_pointer(|ty| types.intern(ty));
    let view = types.intern(Type::ArrayView { element: u8_ty });
    let backing = types.intern(Type::FixedArray {
        element: u8_ty,
        length: 8,
    });
    let mut constants = ConstantInterner::new();
    let data = constants.intern(ConstantValue::DataPointer {
        target: "backing".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(3.into()),
    });
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 2.into(),
        capacity: None,
    });
    let data_image = jai_semantic_model::DataImage {
        bytes: vec![0; 8],
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "backing".into(),
            ty: backing,
            offset: 0,
        }],
        allocations: vec![jai_semantic_model::DataImageAllocation {
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            symbol: "backing".into(),
            offset: 0,
            size: 8,
            align: 1,
        }],
        relocations: Vec::new(),
    };
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&data_image);

    let pointer_operand = "getelementptr (i8, ptr @backing, i64 3)";
    assert_eq!(
        native_initializer(&emitter, data, pointer, false)
            .map(|(_, value)| value)
            .unwrap(),
        pointer_operand
    );
    assert_eq!(
        native_initializer(&emitter, descriptor, view, false)
            .map(|(_, value)| value)
            .unwrap(),
        format!("{{ i64 2, ptr {pointer_operand} }}")
    );
}

#[test]
fn descriptor_pointer_addend_overflow_reports_descriptor_type() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let view = types.intern(Type::ArrayView { element: u8_ty });
    let mut constants = ConstantInterner::new();
    let data = constants.intern(ConstantValue::DataPointer {
        target: "backing".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(num_bigint::BigInt::from(1) << 70usize),
    });
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 1.into(),
        capacity: None,
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    assert!(matches!(
        native_initializer(&emitter, descriptor, view, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == view && message.contains("signed relocation")
    ));
}

#[test]
fn descriptor_nonpointer_data_reports_descriptor_type() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let view = types.intern(Type::ArrayView { element: u8_ty });
    let mut constants = ConstantInterner::new();
    let data = constants.intern(ConstantValue::Integer(7.into()));
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 1.into(),
        capacity: None,
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    assert!(matches!(
        native_initializer(&emitter, descriptor, view, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == view && message.contains("not a pointer constant")
    ));
}

#[test]
fn llvm_rejects_a_data_pointer_addend_outside_relocation_width() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let data = constants.intern(ConstantValue::DataPointer {
        target: "backing".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(num_bigint::BigInt::from(1) << 70usize),
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    assert!(matches!(
        native_initializer(&emitter, data, pointer, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { message, .. })
            if message.contains("signed relocation")
    ));
}

#[test]
fn emits_resizable_array_constants_with_the_runtime_descriptor_shape() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let array_ty = types.intern(Type::ResizableArray { element: u8_ty });
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: array_ty,
        data: null,
        count: 2.into(),
        capacity: Some(3.into()),
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert_eq!(
        native_initializer(&emitter, descriptor, array_ty, false)
            .map(|(_, value)| value)
            .unwrap(),
        "{ i64 2, ptr null, i64 3, { ptr, ptr } zeroinitializer }"
    );
}

#[test]
fn nested_aggregate_constants_use_recursive_layout_values() {
    let mut types = TypeInterner::new();
    let int_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let array_ty = types.intern(Type::ResizableArray { element: u8_ty });
    let mut aggregates = AggregateStore::new();
    let allocator = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Allocator".into(),
        source_fingerprint: 1,
    });
    let inner = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "NestedInner".into(),
        source_fingerprint: 2,
    });
    let outer = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "NestedOuter".into(),
        source_fingerprint: 3,
    });
    let inner_ty = types.intern(Type::Aggregate {
        definition: inner,
        arguments: Vec::new(),
    });
    let outer_ty = types.intern(Type::Aggregate {
        definition: outer,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(allocator)
        .unwrap()
        .publish_test_fields(vec![
            (
                "proc".into(),
                jai_semantic_model::test_fixtures::default_field(pointer_ty),
                Vec::new(),
            ),
            (
                "data".into(),
                jai_semantic_model::test_fixtures::default_field(pointer_ty),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, allocator);
    aggregates.get_mut(inner).unwrap().publish_test_fields(vec![
        (
            "marker".into(),
            jai_semantic_model::test_fixtures::default_field(u8_ty),
            Vec::new(),
        ),
        (
            "items".into(),
            jai_semantic_model::test_fixtures::default_field(array_ty),
            Vec::new(),
        ),
        (
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(int_ty),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, inner);
    aggregates.get_mut(outer).unwrap().publish_test_fields(vec![
        (
            "inner".into(),
            jai_semantic_model::test_fixtures::default_field(inner_ty),
            Vec::new(),
        ),
        (
            "tail".into(),
            jai_semantic_model::test_fixtures::default_field(int_ty),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, outer);
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: array_ty,
        data: null,
        count: 0.into(),
        capacity: Some(0.into()),
    });
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let inner_value = constants.intern(ConstantValue::Aggregate {
        ty: inner_ty,
        fields: vec![(None, seven), (None, descriptor), (None, seven)],
    });
    let outer_value = constants.intern(ConstantValue::Aggregate {
        ty: outer_ty,
        fields: vec![
            (Some("inner".into()), inner_value),
            (Some("tail".into()), seven),
        ],
    });
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![int_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9203), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(outer_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let value = builder
        .append_constant(entry, outer_ty, outer_value, None)
        .unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let result = builder.append_constant(entry, int_ty, seven, None).unwrap();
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
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let ir = emitter
        .emit_module(&[("nested_aggregate_constant", &function)])
        .unwrap();
    assert!(
        ir.contains("{ i64, ptr, i64, { ptr, ptr } } zeroinitializer"),
        "nested allocator value lost its type, IR:\n{ir}"
    );
    assert!(
        ir.contains("[7 x i8] zeroinitializer"),
        "layout padding was not emitted, IR:\n{ir}"
    );
}

#[test]
fn packed_struct_constants_preserve_the_packed_llvm_layout() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let packed = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PackedConstant".into(),
        source_fingerprint: 9212,
    });
    let packed_ty = types.intern(Type::Aggregate {
        definition: packed,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(packed).unwrap();
    definition.no_padding = true;
    definition.publish_test_fields(vec![
        (
            "first".into(),
            jai_semantic_model::test_fixtures::default_field(u8_ty),
            Vec::new(),
        ),
        (
            "second".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, packed);
    let mut constants = ConstantInterner::new();
    let first = constants.intern(ConstantValue::Integer(13.into()));
    let second = constants.intern(ConstantValue::Integer(29.into()));
    let value = constants.intern(ConstantValue::Aggregate {
        ty: packed_ty,
        fields: vec![(None, first), (None, second)],
    });
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9212), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(packed_ty, 1);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let constant = builder
        .append_constant(entry, packed_ty, value, None)
        .unwrap();
    builder.append_store(entry, place, constant, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[("packed_constant", &function)])
        .unwrap();

    assert!(
        ir.contains("store <{ i8, i64 }> <{ i8 13, i64 29 }>,"),
        "packed constant type and literal diverged:\n{ir}"
    );
}

#[test]
fn union_constant_storage_matches_layout_size_and_alignment() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut aggregates = AggregateStore::new();
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "SizedConstantUnion".into(),
        source_fingerprint: 9210,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    aggregates.get_mut(union).unwrap().publish_test_fields(vec![
        (
            "narrow".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
        (
            "wide".into(),
            jai_semantic_model::test_fixtures::default_field(s64),
            Vec::new(),
        ),
        (
            "pointed".into(),
            jai_semantic_model::test_fixtures::default_field(pointer),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let mut constants = ConstantInterner::new();
    let value = constants.intern(ConstantValue::Integer(41.into()));
    let aggregate = constants.intern(ConstantValue::Aggregate {
        ty: union_ty,
        fields: vec![(Some("narrow".into()), value)],
    });
    let target_pointer = constants.intern(ConstantValue::DataPointer {
        target: "target".into(),
        addend: jai_semantic_model::ByteAddend::zero(),
    });
    let pointer_aggregate = constants.intern(ConstantValue::Aggregate {
        ty: union_ty,
        fields: vec![(Some("pointed".into()), target_pointer)],
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    let layout = emitter.layout_for(union_ty).unwrap();
    assert_eq!(layout.size, 8);
    assert_eq!(layout.align, 8);
    assert_eq!(
        inspect_type(&emitter, |types| types.ty(union_ty)),
        "[8 x i8]"
    );
    let (storage_type, storage_value) =
        native_initializer(&emitter, aggregate, union_ty, true).unwrap();
    assert_eq!(storage_type, "<{ i32, [4 x i8] }>");
    assert_eq!(storage_value, "<{ i32 41, [4 x i8] zeroinitializer }>");

    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9210), signature);
    let entry = builder.create_block();
    builder
        .append_constant(entry, union_ty, aggregate, None)
        .unwrap();
    builder
        .append_constant(entry, union_ty, pointer_aggregate, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let globals = BTreeMap::from(
        [("target".into(), jai_semantic_model::NativeCompilerGlobal {
            source: None,
            logical_size: 4,
            alignment: 1,
            bytes: vec![59, 0, 0, 0],
            relocations: Vec::new(),
            placement: jai_semantic_model::NativeDataPlacement::Writable,
        })],
    );
    let ir = emitter
        .with_global_data(&globals)
        .emit_module(&[("union_constant_storage", &function)])
        .unwrap();
    assert!(
        ir.contains("load [8 x i8], ptr @__jai_aggregate_constant_"),
        "union bytes were not loaded at the layout size:\n{ir}"
    );
    assert!(
        ir.contains("zeroinitializer }>, align 8"),
        "union storage did not retain its layout alignment and zero padding:\n{ir}"
    );
    assert!(
        ir.contains("<{ ptr @target }>"),
        "pointer union member lost its native relocation:\n{ir}"
    );
}

#[test]
fn tagged_union_constant_storage_resolves_tag_and_positional_payload() {
    let mut types = TypeInterner::new();
    let tag_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "TaggedStorageUnion".into(),
        source_fingerprint: 9211,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    let mut constants = ConstantInterner::new();
    let tag = constants.intern(ConstantValue::Integer(2.into()));
    let value = constants.intern(ConstantValue::Integer(9.into()));
    let definition = aggregates.get_mut(union).unwrap();
    definition.union_tag = Some(jai_semantic_model::UnionTag {
        name: "kind".into(),
        ty: tag_ty,
        default: None.into(),
        inferred: false,
    });
    definition.publish_test_fields(vec![(
        "value".into(),
        jai_semantic_model::FieldSpec {
            ty: jai_semantic_model::FieldTypeSpec::Known(s32),
            initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
            union_tag: Some(tag).into(),
            layout: jai_semantic_model::AggregateMemberLayout {
                alignment: None,
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            },
            exposure: jai_semantic_model::AggregateMemberExposure::Direct,
        },
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let aggregate = constants.intern(ConstantValue::Aggregate {
        ty: union_ty,
        fields: vec![(Some("kind".into()), tag), (None, value)],
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    let (_, storage) =
        native_initializer(&emitter, aggregate, union_ty, true).expect("tagged union storage");
    assert!(storage.contains("i8 2"), "tag is missing from {storage}");
    assert!(
        storage.contains("i32 9"),
        "positional payload is missing from {storage}"
    );
}

#[test]
fn struct_constant_storage_rejects_unknown_named_fields() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "StorageNestedUnion".into(),
        source_fingerprint: 9212,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(union)
        .unwrap()
        .publish_test_fields(vec![(
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let record = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "StorageRecord".into(),
        source_fingerprint: 9213,
    });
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
                jai_semantic_model::test_fixtures::default_field(s32),
                Vec::new(),
            ),
            (
                "nested".into(),
                jai_semantic_model::test_fixtures::default_field(union_ty),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, record);
    let mut constants = ConstantInterner::new();
    let first = constants.intern(ConstantValue::Integer(17.into()));
    let payload = constants.intern(ConstantValue::Integer(19.into()));
    let nested = constants.intern(ConstantValue::Aggregate {
        ty: union_ty,
        fields: vec![(Some("value".into()), payload)],
    });
    let valid = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![
            (Some("first".into()), first),
            (Some("nested".into()), nested),
        ],
    });
    let invalid = constants.intern(ConstantValue::Aggregate {
        ty: record_ty,
        fields: vec![
            (Some("missing".into()), payload),
            (None, first),
            (Some("nested".into()), nested),
        ],
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    let (_, storage) = native_initializer(&emitter, valid, record_ty, true)
        .expect("inline union must use the storage representation");
    assert!(
        storage.contains("i32 17"),
        "first field is missing from {storage}"
    );
    assert!(
        storage.contains("i32 19"),
        "union payload is missing from {storage}"
    );
    assert!(
        native_initializer(&emitter, valid, record_ty, false)
            .map(|(_, value)| value)
            .is_err(),
        "ordinary aggregate constants do not represent inline unions"
    );
    assert!(matches!(
        native_initializer(&emitter, invalid, record_ty, true),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == record_ty
                && message == "aggregate `StorageRecord` has no direct member `missing`"
    ));
}

#[test]
fn array_view_constants_follow_layout_field_order() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let int_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let element = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let view = types.intern(Type::ArrayView { element });
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data: null,
        count: 3.into(),
        capacity: None,
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert_eq!(
        native_initializer(&emitter, descriptor, view, false)
            .map(|(_, value)| value)
            .unwrap(),
        "{ i64 3, ptr null }"
    );
    assert_eq!(inspect_type(&emitter, |types| types.ty(pointer)), "ptr");
    assert_eq!(inspect_type(&emitter, |types| types.ty(int_ty)), "i64");
}

#[test]
fn lowers_aggregate_array_descriptor_to_private_data_global() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let string_ty = types.intern(Type::Primitive(PrimitiveType::String));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let view_ty = types.intern(Type::ArrayView { element: string_ty });
    let mut constants = ConstantInterner::new();
    let first = constants.intern(ConstantValue::String(b"x".to_vec()));
    let second = constants.intern(ConstantValue::String(b"yz".to_vec()));
    let data = constants.intern(ConstantValue::Aggregate {
        ty: string_ty,
        fields: vec![(None, first), (None, second)],
    });
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view_ty,
        data,
        count: 2.into(),
        capacity: None,
    });
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9202), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(view_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let value = builder
        .append_constant(entry, view_ty, descriptor, None)
        .unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let result = builder.append_constant(entry, s32, zero, None).unwrap();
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("aggregate_descriptor", &function)])
    .unwrap();
    let data_symbol = format!(
        "__jai_array_data_{}",
        data.interned_index().expect("array data is interned")
    );
    assert!(
        ir.contains(&format!(
            "@{data_symbol} = private constant <{{ {{ i64, ptr }}, {{ i64, ptr }} }}>"
        )),
        "missing aggregate data global, IR:\n{ir}"
    );
    assert!(
        ir.contains(&format!("ptr @{data_symbol}")),
        "descriptor does not point at aggregate data global, IR:\n{ir}"
    );
    assert!(
        ir.contains(&format!(
            "@__jai_string_{}",
            first.interned_index().expect("first string is interned")
        )),
        "first string payload is missing, IR:\n{ir}"
    );
    assert!(
        ir.contains(&format!(
            "@__jai_string_{}",
            second.interned_index().expect("second string is interned")
        )),
        "second string payload is missing, IR:\n{ir}"
    );
}

#[test]
fn lowers_sparse_fixed_array_descriptor_data_with_zero_holes() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let storage = types.intern(Type::FixedArray {
        element: s32,
        length: 4,
    });
    let view = types.intern(Type::ArrayView { element: s32 });
    let mut constants = ConstantInterner::new();
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let data = constants.intern(ConstantValue::Aggregate {
        ty: storage,
        fields: vec![(Some("2".into()), seven)],
    });
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 3.into(),
        capacity: None,
    });
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9203), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, view, descriptor, None)
        .unwrap();
    let place = builder.add_stack_place(view, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let result = builder.append_constant(entry, s32, zero, None).unwrap();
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("sparse_descriptor", &function)])
    .unwrap();
    let symbol = format!(
        "__jai_array_data_{}",
        data.interned_index().expect("array data is interned")
    );
    assert!(
        ir.contains(&format!(
            "@{symbol} = private constant <{{ [8 x i8], i32, [4 x i8] }}> <{{ [8 x i8] zeroinitializer, i32 7, [4 x i8] zeroinitializer }}>"
        )),
        "sparse backing global is not zero-filled: {ir}"
    );
}

/// Integer ConstId materialised at a non-integer place (imported aggregate
/// field-default residual) must be rejected before LLVM sees a mismatched
/// literal for `{ i64, ptr }`, float, or aggregate storage.
#[test]
fn constant_integer_at_string_place_is_rejected_at_llvm_boundary() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let string_ty = types.intern(Type::Primitive(PrimitiveType::String));
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert!(matches!(
        native_initializer(&emitter, zero, string_ty, false).map(|(_, value)| value),
        Err(CodegenError::UnsupportedType { .. })
    ));
}

/// Float ConstId at an integer place is rejected before LLVM can see a
/// destination-shaped zero or an invalid bitcast.
#[test]
fn constant_float_at_integer_place_is_rejected_at_llvm_boundary() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let mut constants = ConstantInterner::new();
    let pi = constants.intern(ConstantValue::Float(jai_semantic_model::FloatLiteral {
        lexeme: "3.1415".into(),
        kind: jai_parse::NumberKind::DecimalFloat,
    }));
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert!(matches!(
        native_initializer(&emitter, pi, u32_ty, false).map(|(_, value)| value),
        Err(CodegenError::UnsupportedType { .. })
    ));
}

/// A Bool destination cannot accept an Integer constant at the LLVM boundary.
#[test]
fn constant_integer_at_bool_place_is_rejected_at_llvm_boundary() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let mut constants = ConstantInterner::new();
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert!(matches!(
        native_initializer(&emitter, seven, bool_ty, false).map(|(_, value)| value),
        Err(CodegenError::UnsupportedType { .. })
    ));
    assert!(matches!(
        native_initializer(&emitter, zero, bool_ty, false).map(|(_, value)| value),
        Err(CodegenError::UnsupportedType { .. })
    ));
}

#[test]
fn procedure_address_constant_emits_a_typed_function_pointer() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let pointer = types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let address = constants.intern(ConstantValue::ProcedureAddress {
        symbol: "trace_target$abc123".into(),
        ty: pointer,
        callable: jai_semantic_model::ExecutableCallableIdentity {
            origin: jai_semantic_model::ExecutableCallableOrigin::Declaration {
                provider: jai_semantic_model::ExecutableProviderDeclaration {
                    source: jai_semantic_model::ExecutableSourceIdentity {
                        owner: jai_base::SourceOwnerIdentity::Instance(
                            jai_base::InstanceSourceOwner {
                                unit: jai_base::UnitId(1),
                                instance: jai_base::UnitInstanceFingerprint([1; 32]),
                            },
                        ),
                        revision: jai_base::SourceRevision(1),
                    },
                    declaration_slot: 1,
                    declaration_fingerprint: [1; 32],
                },
                body_slot: 1,
                body_fingerprint: [1; 32],
            },
            specialization: None,
        },
        callable_signature: None,
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    assert_eq!(
        native_initializer(&emitter, address, pointer, false)
            .map(|(_, value)| value)
            .unwrap(),
        "@\"trace_target$abc123\""
    );
    assert!(matches!(
        native_initializer(&emitter, address, s64, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { ty, .. }) if ty == s64
    ));
}

#[test]
fn absolute_pointer_constants_emit_typed_relocation_free_addresses() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let pointer = types.intern(Type::Pointer {
        pointee: void,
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
    let mut constants = ConstantInterner::new();
    let high_bit = constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer,
        address: (num_bigint::BigInt::from(1u8) << 64usize) - num_bigint::BigInt::from(1u8),
    });
    let procedure_address = constants.intern(ConstantValue::AbsolutePointer {
        ty: procedure,
        address: 1.into(),
    });
    let integer = constants.intern(ConstantValue::Integer(1.into()));
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    assert_eq!(
        native_initializer(&emitter, high_bit, pointer, false)
            .map(|(_, value)| value)
            .unwrap(),
        "inttoptr (i64 -1 to ptr)"
    );
    assert_eq!(
        native_initializer(&emitter, procedure_address, procedure, false)
            .map(|(_, value)| value)
            .unwrap(),
        "inttoptr (i64 1 to ptr)"
    );
    assert!(matches!(
        native_initializer(&emitter, integer, pointer, false).map(|(_,value)|value),
        Err(CodegenError::UnsupportedType { ty, .. }) if ty == pointer
    ));
}

#[test]
fn native_any_constant_requires_its_type_info() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let any = types.intern(Type::Primitive(PrimitiveType::Any));
    let i64_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let payload = constants.intern(ConstantValue::Integer(42.into()));
    let value = constants.intern(ConstantValue::Any {
        witness: i64_ty,
        payload,
    });
    let result = constants.intern(ConstantValue::Integer(0.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(903), signature);
    let entry = builder.create_block();
    let slot = builder.add_stack_place(any, 8);
    builder.append_alloc_stack(entry, slot, None).unwrap();
    let erased = builder.append_constant(entry, any, value, None).unwrap();
    builder.append_store(entry, slot, erased, None).unwrap();
    let result = builder.append_constant(entry, s32, result, None).unwrap();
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
    // An Any is the record describing its payload beside a pointer to it.
    // Without the store that holds those records there is no Any to emit,
    // and saying so beats inventing a descriptor only this backend reads.
    let error = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("native_any_constant", &function)])
    .expect_err("an Any without its Type_Info is not emittable");
    assert!(
        matches!(
            &error,
            CodegenError::UnsupportedType { message, .. }
                if message.contains("frozen semantic image") && message.contains("s64")
        ),
        "unexpected error: {error:?}"
    );
}

#[test]
fn nested_resizable_array_constants_use_typed_inner_structs() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let items_ty = types.intern(Type::ResizableArray { element: s32 });
    let occupied_ty = types.intern(Type::ResizableArray { element: bool_ty });
    let mut aggregates = AggregateStore::new();
    let bucket = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "NestedDescriptorBucket".into(),
        source_fingerprint: 9041,
    });
    let bucket_ty = types.intern(Type::Aggregate {
        definition: bucket,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(bucket)
        .unwrap()
        .publish_test_fields(vec![
            (
                "items".into(),
                jai_semantic_model::test_fixtures::default_field(items_ty),
                Vec::new(),
            ),
            (
                "occupied".into(),
                jai_semantic_model::test_fixtures::default_field(occupied_ty),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, bucket);
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let items = constants.intern(ConstantValue::ArrayDescriptor {
        ty: items_ty,
        data: null,
        count: 0.into(),
        capacity: Some(0.into()),
    });
    let occupied = constants.intern(ConstantValue::ArrayDescriptor {
        ty: occupied_ty,
        data: null,
        count: 0.into(),
        capacity: Some(0.into()),
    });
    let aggregate = constants.intern(ConstantValue::Aggregate {
        ty: bucket_ty,
        fields: vec![
            (Some("items".into()), items),
            (Some("occupied".into()), occupied),
        ],
    });
    let result = constants.intern(ConstantValue::Integer(0.into()));
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9041), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(bucket_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let value = builder
        .append_constant(entry, bucket_ty, aggregate, None)
        .unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let result = builder.append_constant(entry, s32, result, None).unwrap();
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
    LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("nested_descriptor_constants", &function)])
    .unwrap();
}

#[test]
fn sparse_constant_materializes_at_each_destination_without_a_template() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"
Packet :: struct #no_padding { kind: u8; index: int = -1; offset: float64 = -0.0; body: [4087]u8; }
assign :: (p: *Packet) #no_context { p.* = .{}; }
fresh :: () -> Packet #no_context { return .{}; }
accept :: (p: Packet) -> int #no_context { return p.index; }
pass :: () -> int #no_context { return accept(.{}); }
"#;
        let names = ["assign", "fresh", "pass", "accept"];
        for physical in [
            jai_semantic_model::Target::LinuxX64,
            jai_semantic_model::Target::Wasm64,
            jai_semantic_model::Target::LinuxArm64,
        ] {
            let target = FrozenTarget::of(physical);
            let program = SourceProgram::build(source, &names, physical);
            let stores = program.image();
            let bodies = names.map(|name| (name, program.body(name)));
            for bulk in [true, false] {
                let ir = LlvmModuleEmitter::new_with_aggregates(
                    stores.types(),
                    stores.constants(),
                    stores.aggregates(),
                    &target,
                )
                .with_bulk_memory(bulk)
                .emit_module(&bodies)
                .unwrap();
                for name in ["assign", "fresh", "pass"] {
                    let body = function_ir(&ir, name);
                    if physical != jai_semantic_model::Target::Wasm64 || !bulk {
                        assert!(
                            body.contains("@__jai_aggregate_constant_")
                                && !body.contains("@llvm.memset"),
                            "{name}: {body}"
                        );
                        continue;
                    }
                    assert!(
                        !body.contains("@__jai_aggregate_constant_")
                            && !body.contains("@llvm.memcpy"),
                        "{name}: {body}"
                    );
                    assert!(
                        body.contains("@llvm.memset.inline.p0.i64")
                            && body.contains("i8 0, i64 4104,"),
                        "{body}"
                    );
                    assert!(
                        body.contains("store i64 -1,")
                            && body.contains("store double -0.")
                            && body.contains(", i64 9\n"),
                        "{body}"
                    );
                }
                if physical == jai_semantic_model::Target::Wasm64 && bulk {
                    assert!(
                        !ir.contains("@__jai_aggregate_constant_"),
                        "unused template in {ir}"
                    );
                }
            }
        }
    });
}

#[test]
fn sparse_constant_materializes_a_backing_only_for_address_uses() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"
Packet :: struct { delta: int = -1; data: [4088]u8; }
assign :: (p: *Packet) #no_context { p.* = .{}; }
choose :: (yes: bool) -> Packet #no_context { return ifx yes then Packet.{} else Packet.{delta = 37}; }
Dense :: struct { a: [5]int = .[1,2,3,4,5]; tail: [2048]u8; }
copy_dense :: (p: *Dense) #no_context { p.* = .{}; }
"#;
        let names = ["assign", "choose", "copy_dense"];
        let physical = jai_semantic_model::Target::Wasm64;
        let target = FrozenTarget::of(physical);
        let program = SourceProgram::build(source, &names, physical);
        let stores = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        )
        .with_bulk_memory(true)
        .emit_module(&names.map(|name| (name, program.body(name))))
        .unwrap();
        let assign = function_ir(&ir, "assign");
        assert!(
            assign.contains("@llvm.memset") && !assign.contains("@__jai_aggregate_constant_"),
            "{assign}"
        );
        let choose = function_ir(&ir, "choose");
        assert_eq!(
            choose.matches("@__jai_aggregate_constant_").count(),
            2,
            "{choose}"
        );
        let dense = function_ir(&ir, "copy_dense");
        assert!(
            dense.contains("@llvm.memcpy") && dense.contains("@__jai_aggregate_constant_"),
            "{dense}"
        );
    });
}

#[test]
fn sparse_constant_materializes_once_across_wasm_units() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"
Fn :: #type () -> int #no_context;
answer :: () -> int #no_context {return 31;}
Packet :: struct { stamp: int = 0x1234_5678_4321_9876; callback: Fn = answer; tail: [4080]u8; }
#program_export first :: (p: *Packet, mode: s32) #c_call #no_context {
    if mode == 2 { p.* = .{stamp=0x1234_5678_4321_9877}; return; }
    if mode == 3 { p.* = .{stamp=0x1234_5678_4321_9878}; return; }
    p.* = ifx mode == 1 then Packet.{} else Packet.{stamp=0x1234_5678_4321_9879};
}
#program_export second :: (p: *Packet, mode: s32) #c_call #no_context {
    if mode == 2 { p.* = .{stamp=0x1234_5678_4321_9877}; return; }
    if mode == 3 { p.* = .{stamp=0x1234_5678_4321_9879}; return; }
    p.* = ifx mode == 1 then Packet.{} else Packet.{stamp=0x1234_5678_4321_9878};
}
"#;
        let target = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
        let program = SourceProgram::build(source, &["first", "second"], target.physical());
        let image = program.image();
        let mut emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_bulk_memory(true);
        let toolchain = required_toolchain();
        // Each side must exercise both a reset (fill) and an address use
        // (phi input), including the owner of the shared definition.
        let split = CguOptions {
            jobs: 2,
            min_functions: 0,
            ..Default::default()
        };
        let (_, all) = emitter.prepare_program(&program.0).unwrap();
        let plan = CguPlan::new(
            all.iter()
                .map(|(name, body)| (*name, body.function().instructions.len())),
            [],
            split,
        )
        .unwrap();
        // Whichever side owns data must define the other side's mode 0
        // template even though the owner only fills that value (mode 3).
        let mut owners = ["first", "second"].map(|name| plan.owner(program.symbol(name)).unwrap());
        owners.sort_unstable();
        assert_eq!(owners, [0, 1]);
        let mut objects = toolchain
            .compile_certified_program_cgus(&mut emitter, &program.0, &Default::default(), split)
            .unwrap()
            .objects;
        assert_eq!(objects.len(), split.jobs);
        objects.push(
            WasmHostedStartup::new()
                .compile_object(&toolchain, &target, &Default::default())
                .unwrap(),
        );
        let root = jai_test_support::TestRoot::new("wasm-shared-initializer");
        let paths = objects
            .iter()
            .enumerate()
            .map(|(i, bytes)| {
                let path = root.join(format!("unit{i}.o"));
                std::fs::write(&path, bytes).unwrap();
                path
            })
            .collect::<Vec<_>>();
        let wasm = super::wasm_abi::wasm64_shared_module(
            &root,
            target,
            &paths.iter().map(|p| p.as_path()).collect::<Vec<_>>(),
            &["first", "second"],
            "shared",
        );
        let bytes = std::fs::read(&wasm).unwrap();
        let linked = object::File::parse(bytes.as_slice()).unwrap();
        let data = linked.section_by_name("<data>").unwrap().data().unwrap();
        let copies = |stamp: u64| {
            data.windows(8)
                .filter(|w| *w == stamp.to_le_bytes())
                .count()
        };
        // Two separate choices need the first template. A plain assignment
        // of a different constant must leave no template after the link.
        assert_eq!(copies(0x1234_5678_4321_9876), 1);
        assert_eq!(copies(0x1234_5678_4321_9877), 0);
        assert_eq!(copies(0x1234_5678_4321_9879), 1);
        assert_eq!(copies(0x1234_5678_4321_9878), 1);
        super::wasm_abi::run_node_wasm64(
            &wasm,
            r#"
const assert = require('node:assert/strict');
const module = new WebAssembly.Module(require('node:fs').readFileSync(process.argv[1]));
const unexpected = () => assert.fail("unexpected check or output");
const env = { wasm_write_string: unexpected, wasm_debug_break: unexpected };
const {memory, first, second} = new WebAssembly.Instance(module, {env}).exports;
const p = BigInt(memory.grow(1n)) * 65536n;
const bytes = new Uint8Array(memory.buffer, Number(p), 4096);
const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
const stamp = 0x1234567843219876n;
let callback;
for (const [write, mode, expected] of [
    [first, 0, stamp + 3n], [second, 0, stamp + 2n],
    [first, 1, stamp], [second, 1, stamp],
    [first, 2, stamp + 1n], [second, 2, stamp + 1n],
    [first, 3, stamp + 2n], [second, 3, stamp + 3n]]) {
    bytes.fill(255);
    write(p, mode);
    assert.equal(view.getBigInt64(0, true), expected);
    callback ??= view.getBigUint64(8, true);
    assert.notEqual(callback, 0n);
    assert.equal(view.getBigUint64(8, true), callback);
    assert(bytes.subarray(16).every(byte => byte === 0));
}
"#,
            "split Wasm constants",
        )
        .unwrap();
    });
}

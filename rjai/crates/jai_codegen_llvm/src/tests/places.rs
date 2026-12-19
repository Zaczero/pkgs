use super::*;

#[test]
fn emits_declared_under_alignment_on_local_storage_and_accesses() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let initial_values =
        [7, 11, 13, 17].map(|value| constants.intern(ConstantValue::Integer(value.into())));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9201), signature);
    let entry = builder.create_block();
    let places = [(s32, 2), (s64, 4), (s32, 16), (s32, 4096)]
        .map(|(ty, alignment)| builder.add_stack_place(ty, alignment));
    for ((ty, _), (place, initial)) in [(s32, 2), (s64, 4), (s32, 16), (s32, 4096)]
        .into_iter()
        .zip(places.iter().copied().zip(initial_values))
    {
        builder.append_alloc_stack(entry, place, None).unwrap();
        let initial = builder.append_constant(entry, ty, initial, None).unwrap();
        builder.append_store(entry, place, initial, None).unwrap();
    }
    let loads = places
        .iter()
        .map(|place| builder.append_load(entry, *place, None).unwrap())
        .collect::<Vec<_>>();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loads[0]],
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
    .emit_module(&[("under_aligned_local", &function)])
    .unwrap();
    assert!(
        ir.contains("%1 = alloca i32, align 2")
            && ir.contains("%2 = alloca i64, align 4")
            && ir.contains("%3 = alloca i32, align 16")
            && ir.contains("%4 = alloca i32, align 4096"),
        "allocations did not retain their declared alignments:\n{ir}"
    );
    for (index, ty, declared, access) in [
        (0, "i32", 2, 2),
        (1, "i64", 4, 4),
        (2, "i32", 16, 16),
        (3, "i32", 4096, 4096),
    ] {
        let stores = ir
            .lines()
            .filter(|line| {
                line.contains(&format!("store {ty}"))
                    && line.contains(&format!("ptr %{},", index + 1))
            })
            .collect::<Vec<_>>();
        let loads = ir
            .lines()
            .filter(|line| line.contains(&format!("load {ty}, ptr %{},", index + 1)))
            .collect::<Vec<_>>();
        assert_eq!(stores.len(), 1, "IR: {ir}");
        assert_eq!(loads.len(), 1, "IR: {ir}");
        assert!(
            stores[0].ends_with(&format!("align {access}"))
                && loads[0].ends_with(&format!("align {access}")),
            "place %p{index} declared alignment {declared}, but accesses were:\n{}\n{}",
            stores[0],
            loads[0]
        );
    }
}

#[test]
fn lowers_typed_pointer_offsets_into_target_element_geps() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let array = types.intern(Type::FixedArray {
        element: s32,
        length: 2,
    });
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let nine = constants.intern(ConstantValue::Integer(9.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(21), signature);
    let entry = builder.create_block();
    // As with an expansion, reserve the caller's continuation before
    // creating the block that supplies its place and ordinary SSA value.
    let resume = builder.create_block();
    let dead = builder.create_block();
    let ready = builder.create_block();
    let address = builder
        .add_block_parameter(ready, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let values = builder.add_stack_place(array, 4);
    builder.append_alloc_stack(entry, values, None).unwrap();
    let zero_value = builder.append_constant(entry, s32, zero, None).unwrap();
    let one_value = builder.append_constant(entry, s32, one, None).unwrap();
    let first = builder
        .append_project_index_at(entry, values, zero_value, s32, 4, true, None)
        .unwrap();
    let second = builder
        .append_project_index_at(entry, values, one_value, s32, 4, true, None)
        .unwrap();
    let seven_value = builder.append_constant(entry, s32, seven, None).unwrap();
    builder
        .append_store(entry, first, seven_value, None)
        .unwrap();
    builder
        .append_store(entry, second, seven_value, None)
        .unwrap();
    let first_pointer = builder
        .append_address_of(entry, pointer, first, None)
        .unwrap();
    let shifted = builder
        .append_pointer_offset(entry, pointer, first_pointer, one_value, false, None)
        .unwrap();
    // The dead predecessor must not contribute a phi input.
    for (from, argument) in [(entry, shifted), (dead, first_pointer)] {
        builder
            .set_terminator(
                from,
                Terminator::Branch {
                    target: ready,
                    arguments: vec![argument],
                },
                None,
            )
            .unwrap();
    }
    let shifted_place = builder
        .append_project_dereference(ready, address, s32, 4, None)
        .unwrap();
    let nine_value = builder.append_constant(ready, s32, nine, None).unwrap();
    builder
        .set_terminator(
            ready,
            Terminator::Branch {
                target: resume,
                arguments: vec![],
            },
            None,
        )
        .unwrap();
    builder
        .append_store(resume, shifted_place, nine_value, None)
        .unwrap();
    let result = builder.append_load(resume, second, None).unwrap();
    builder
        .set_terminator(
            resume,
            jai_jir::Terminator::Return {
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
    .object_fixture(
        &[("pointer_offset", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(ir.contains("getelementptr i32, ptr"), "IR: {ir}");
    let dead_body = ir
        .split_once("bb2:")
        .unwrap()
        .1
        .split_once("bb3:")
        .unwrap()
        .0;
    assert!(dead_body.contains("unreachable"), "IR: {ir}");
    let root = jai_test_support::TestRoot::new("codegen-llvm-pointer-offset");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root.join("codegen-llvm-pointer-offset-start.s");
    let startup_object = root.join("codegen-llvm-pointer-offset-start.o");
    let executable = root.join("codegen-llvm-pointer-offset");
    std::fs::write(
        &startup_source,
        jai_no_context_exit_startup("pointer_offset"),
    )
    .unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 9);
}

#[test]
fn lowers_dynamic_view_count_and_index_through_native_descriptor() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let view = types.intern(Type::ArrayView { element: s32 });
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let build = |index_type| {
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(22), signature.clone());
        let entry = builder.create_block();
        let root = builder.add_data_image_place(
            view,
            8,
            jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(1)),
            "view",
        );
        let index = builder
            .append_constant(entry, index_type, one, None)
            .unwrap();
        let _count = builder.append_array_count(entry, int, root, None).unwrap();
        let element = builder
            .append_project_index_at(entry, root, index, s32, 4, true, None)
            .unwrap();
        let result = builder.append_load(entry, element, None).unwrap();
        builder
            .set_terminator(
                entry,
                jai_jir::Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    };
    let function = build(int);
    let narrow = build(types.intern(Type::Primitive(PrimitiveType::U8)));
    let wide = build(types.intern(Type::Primitive(PrimitiveType::S128)));
    let image = DataImage {
        bytes: vec![
            2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 9, 0, 0, 0,
        ],
        roots: vec![
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "view".into(),
                ty: view,
                offset: 0,
            },
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "items".into(),
                ty: types.intern(Type::FixedArray {
                    element: s32,
                    length: 2,
                }),
                offset: 16,
            },
        ],
        allocations: vec![
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "view".into(),
                offset: 0,
                size: 16,
                align: 8,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "items".into(),
                offset: 16,
                size: 8,
                align: 4,
            },
        ],
        relocations: vec![jai_semantic_model::DataImageRelocation {
            offset: 8,
            target: jai_semantic_model::DataImageRelocationTarget::Allocation("items".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        }],
    };
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_data_image(&image)
    .object_fixture(
        &[
            ("dynamic_view", &function),
            ("view_narrow", &narrow),
            ("view_wide", &wide),
        ],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(ir.contains("load i64, ptr @view"), "IR: {ir}");
    assert!(ir.contains("call void @llvm.trap()"), "IR: {ir}");
    assert!(ir.contains("getelementptr i32, ptr %"), "IR: {ir}");
    // All three functions use the same in-range element. Their descriptor
    // count loads must not vary with the type used to spell that index.
    let counts: Vec<_> = ir
        .lines()
        .filter(|l| {
            l.split_once(" = load ").is_some_and(|(_, operands)| {
                operands
                    .split_once(',')
                    .is_some_and(|(_, address)| address.starts_with(" ptr @view,"))
            })
        })
        .collect();
    assert_eq!(counts.len(), 6, "IR: {ir}");
    assert!(
        counts.iter().all(|l| l.contains(" = load i64,")),
        "{counts:?}"
    );
    assert!(
        ir.contains("icmp ult i128 1,") && ir.contains("zext i64"),
        "IR: {ir}"
    );
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let emitter = || {
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_data_image(&image)
    };
    // A replacement runtime with only the original hook keeps its four
    // arguments, even for an index whose declared type is wider than s64.
    let legacy = jai_runtime_abi::ARRAY_BOUNDS_CHECK_FAIL_SYMBOL;
    let extension = jai_runtime_abi::ARRAY_BOUNDS_CHECK_FAIL_WIDE_SYMBOL;
    let legacy_ir = emitter()
        .with_check_hooks([legacy.to_owned()])
        .emit_module(&[("view_wide", &wide)])
        .unwrap();
    assert!(
        legacy_ir.contains("call void @__array_bounds_check_fail(i64 1, i64 %"),
        "{legacy_ir}"
    );
    assert!(legacy_ir.contains(", i64 0, ptr null)"), "{legacy_ir}");
    assert!(!legacy_ir.contains(extension), "{legacy_ir}");
    let unchecked_ir = emitter()
        .with_check_hooks([legacy.to_owned(), extension.to_owned()])
        .with_array_bounds_check(false)
        .emit_module(&[
            ("dynamic_view_unchecked", &function),
            ("wide_unchecked", &wide),
        ])
        .unwrap();
    assert!(!unchecked_ir.contains(legacy), "{unchecked_ir}");
    assert!(
        !unchecked_ir.contains("call void @llvm.trap()"),
        "IR: {unchecked_ir}"
    );
    let root_dir = jai_test_support::TestRoot::new(
        "lowers-dynamic-view-count-and-index-through-native-descriptor",
    );
    let object = root_dir.join("codegen-llvm-dynamic-view.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root_dir.join("codegen-llvm-dynamic-view-start.s");
    let startup_object = root_dir.join("codegen-llvm-dynamic-view-start.o");
    let executable = root_dir.join("codegen-llvm-dynamic-view");
    std::fs::write(&startup_source, jai_no_context_exit_startup("dynamic_view")).unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 9);
}

#[test]
fn lowers_scalar_member_places_using_target_layout() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Pair".into(),
        source_fingerprint: 9,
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
    let constant = constants.intern(ConstantValue::Integer(9.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(4), signature);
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
    let value = builder.append_constant(entry, s32, constant, None).unwrap();
    builder.append_store(entry, member, value, None).unwrap();
    let loaded = builder.append_load(entry, member, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loaded],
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
    .emit_module(&[("member", &function)])
    .unwrap();
    assert!(ir.contains("alloca { i32 }"));
    assert!(ir.contains("store i32 9, ptr %1,"), "IR: {ir}");
    assert!(ir.contains("load i32, ptr %1,"), "IR: {ir}");
}

#[test]
fn lowers_aggregate_load_store_and_member_mutation_natively() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PairCopy".into(),
        source_fingerprint: 24,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![
        (
            "first".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
        (
            "second".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    let mut constants = ConstantInterner::new();
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let nine = constants.intern(ConstantValue::Integer(9.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(24), signature);
    let entry = builder.create_block();
    let source = builder.add_stack_place(pair_ty, 4);
    let copy = builder.add_stack_place(pair_ty, 4);
    builder.append_alloc_stack(entry, source, None).unwrap();
    let source_first = builder
        .append_project_member(
            entry,
            source,
            jai_jir::MemberProjection::new("first", s32, 0),
            None,
        )
        .unwrap();
    let source_second = builder
        .append_project_member(
            entry,
            source,
            jai_jir::MemberProjection::new("second", s32, 0),
            None,
        )
        .unwrap();
    let first = builder.append_constant(entry, s32, seven, None).unwrap();
    let second = builder.append_constant(entry, s32, nine, None).unwrap();
    builder
        .append_store(entry, source_first, first, None)
        .unwrap();
    builder
        .append_store(entry, source_second, second, None)
        .unwrap();
    let aggregate = builder.append_load(entry, source, None).unwrap();
    builder.append_alloc_stack(entry, copy, None).unwrap();
    builder.append_store(entry, copy, aggregate, None).unwrap();
    let copied_second = builder
        .append_project_member(
            entry,
            copy,
            jai_jir::MemberProjection::new("second", s32, 0),
            None,
        )
        .unwrap();
    // Unlike the initialization above, this load must snapshot before the mutation.
    let saved = builder.append_load(entry, copy, None).unwrap();
    builder
        .append_store(entry, copied_second, first, None)
        .unwrap();
    builder.append_store(entry, source, saved, None).unwrap();
    let result = builder.append_load(entry, source_second, None).unwrap();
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_bulk_memory(true)
    .object_fixture(
        &[("aggregate_copy", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert_eq!(ir.matches("call void @llvm.memcpy.").count(), 1, "IR: {ir}");
    assert!(
        ir.contains("call void @llvm.memmove.p0.p0.i64(ptr %2, ptr %1, i64 8"),
        "IR: {ir}"
    );
    let root_dir =
        jai_test_support::TestRoot::new("lowers-aggregate-load-store-and-member-mutation-natively");
    let object = root_dir.join("codegen-llvm-aggregate-copy.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root_dir.join("codegen-llvm-aggregate-copy-start.s");
    let startup_object = root_dir.join("codegen-llvm-aggregate-copy-start.o");
    let executable = root_dir.join("codegen-llvm-aggregate-copy");
    std::fs::write(
        &startup_source,
        jai_no_context_exit_startup("aggregate_copy"),
    )
    .unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 9);
}

#[test]
fn native_byte_view_string_cast_preserves_data_and_count() {
    jai_base::run_on_compiler_stack(|| {
        jai_test_support::require_llvm_tools(&["ld.lld"]);
        let program = SourceProgram::build(
            b"convert_bytes :: (bytes: []u8) -> string #no_context { return xx bytes; }",
            &["convert_bytes"],
            jai_semantic_model::Target::LinuxX64,
        );
        let cast = program.body("convert_bytes");
        cast.verify().unwrap();
        let analysis_interners = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        )
        .object_fixture(&[("convert_bytes", cast)], &LlvmCodegenOptions::default())
        .unwrap();
        let root = jai_test_support::TestRoot::new(
            "native-byte-view-string-cast-preserves-data-and-count",
        );
        let object = root.join("byte-view-string.o");
        let startup = root.join("byte-view-string.c");
        let startup_object = root.join("byte-view-string-start.o");
        let executable = root.join("byte-view-string");
        std::fs::write(&object, &ir.object).unwrap();
        let caller_source = concat!(
            "#include <stdint.h>\n",
            "struct view { int64_t count; void *data; };\n",
            "extern void convert_bytes(struct view *, struct view *);\n",
            "static char bytes[] = \"AB\";\n",
            "static struct view nonempty_input = {2, bytes}, nonempty;\n",
            "static struct view empty_input, empty;\n",
            "__attribute__((noreturn, force_align_arg_pointer)) void _start(void) {\n",
            "  convert_bytes(&nonempty_input, &nonempty);\n",
            "  convert_bytes(&empty_input, &empty);\n",
            "  long code = nonempty.count == 2 && ((char *)nonempty.data)[0] == 'A' && ((char *)nonempty.data)[1] == 'B' && empty.count == 0 ? 0 : 1;\n",
            "  __asm__ volatile(\"syscall\" : : \"a\"(60), \"D\"(code) : \"rcx\", \"r11\", \"memory\");\n",
            "  __builtin_unreachable();\n",
            "}\n",
        );
        std::fs::write(&startup, caller_source).unwrap();
        assert!(
            Command::new(jai_test_support::require_llvm_tool("clang"))
                .args(["--target=x86_64-unknown-linux-gnu", "-ffreestanding", "-c"])
                .arg(&startup)
                .arg("-o")
                .arg(&startup_object)
                .status()
                .unwrap()
                .success()
        );
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            &executable,
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        plan.objects.push(object.clone());
        let mut startup_plan = jai_link::StartupPlan::new("_start");
        startup_plan.objects.push(startup_object.clone());
        plan.startup = Some(startup_plan);
        required_linker().link(&plan).unwrap();
        assert_linux_x64_executable(&executable);
        if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            let output = Command::new(&executable).output().unwrap();
            assert_eq!(output.status.code(), Some(0), "IR: {ir}");
        }
    });
}

#[test]
fn lowers_local_union_member_storage_natively() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "BitsNative".into(),
        source_fingerprint: 25,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    aggregates.get_mut(union).unwrap().publish_test_fields(vec![
        (
            "integer".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
        (
            "other".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let mut constants = ConstantInterner::new();
    let value_constant = constants.intern(ConstantValue::Integer(13.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(25), signature);
    let entry = builder.create_block();
    let root = builder.add_stack_place(union_ty, 4);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let member = builder
        .append_project_member(
            entry,
            root,
            jai_jir::MemberProjection::new("integer", s32, 0),
            None,
        )
        .unwrap();
    let value = builder
        .append_constant(entry, s32, value_constant, None)
        .unwrap();
    builder.append_store(entry, member, value, None).unwrap();
    let loaded = builder.append_load(entry, member, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loaded],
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
    .object_fixture(
        &[("union_member", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(ir.contains("alloca [4 x i8]"), "IR: {ir}");
    let root_dir = jai_test_support::TestRoot::new("lowers-local-union-member-storage-natively");
    let object = root_dir.join("codegen-llvm-union-member.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root_dir.join("codegen-llvm-union-member-start.s");
    let startup_object = root_dir.join("codegen-llvm-union-member-start.o");
    let executable = root_dir.join("codegen-llvm-union-member");
    std::fs::write(&startup_source, jai_no_context_exit_startup("union_member")).unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 13);
}

#[test]
fn lowers_tagged_union_tag_and_payload_places_natively() {
    let mut types = TypeInterner::new();
    let tag_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "TaggedNative".into(),
        source_fingerprint: 26,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    let mut constants = ConstantInterner::new();
    let bound_tag = constants.intern(ConstantValue::Integer(1.into()));
    let stored_tag = constants.intern(ConstantValue::Integer(2.into()));
    let value_constant = constants.intern(ConstantValue::Integer(9.into()));
    let decimal_place = constants.intern(ConstantValue::Integer(10.into()));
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
            union_tag: Some(bound_tag).into(),
            ..jai_semantic_model::test_fixtures::default_field(s32)
        },
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(26), signature);
    let entry = builder.create_block();
    let root = builder.add_stack_place(union_ty, 8);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let tag = builder
        .append_project_tag(entry, root, "kind", tag_ty, None)
        .unwrap();
    let payload = builder
        .append_project_member(
            entry,
            root,
            jai_jir::MemberProjection::new("value", s32, 4)
                .union_tag(Some(bound_tag))
                .layout(4, LayoutFieldRole::Physical {
                    overlay_group: None,
                }),
            None,
        )
        .unwrap();
    let tag_value = builder
        .append_constant(entry, tag_ty, stored_tag, None)
        .unwrap();
    let payload_value = builder
        .append_constant(entry, s32, value_constant, None)
        .unwrap();
    // Both accesses occur with the stored tag distinct from the payload binding.
    builder.append_store(entry, tag, tag_value, None).unwrap();
    builder
        .append_store(entry, payload, payload_value, None)
        .unwrap();
    let loaded_tag = builder.append_load(entry, tag, None).unwrap();
    let loaded_payload = builder.append_load(entry, payload, None).unwrap();
    let widened_tag = builder
        .append_cast(entry, s32, loaded_tag, CastKind::Numeric, None)
        .unwrap();
    let decimal_place = builder
        .append_constant(entry, s32, decimal_place, None)
        .unwrap();
    let tens = builder
        .append_binary(
            entry,
            s32,
            widened_tag,
            decimal_place,
            BinaryOp::Mul,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            s32,
            tens,
            loaded_payload,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("tagged_union", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(
        ir.contains("getelementptr inbounds i8, ptr %1, i64 4"),
        "IR: {ir}"
    );
    assert!(ir.contains("load i8, ptr %1, align 8"), "IR: {ir}");
    let root_dir =
        jai_test_support::TestRoot::new("lowers-tagged-union-tag-and-payload-places-natively");
    let object = root_dir.join("codegen-llvm-tagged-union.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root_dir.join("codegen-llvm-tagged-union-start.s");
    let startup_object = root_dir.join("codegen-llvm-tagged-union-start.o");
    let executable = root_dir.join("codegen-llvm-tagged-union");
    std::fs::write(&startup_source, jai_no_context_exit_startup("tagged_union")).unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 29); // tag 2 and payload 9
}

#[test]
fn overlays_are_absent_from_llvm_storage_and_constants() {
    let mut types = TypeInterner::new();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let record = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "OverlayLlvm".into(),
        source_fingerprint: 13,
    });
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(record).unwrap();
    definition.publish_test_fields(vec![
        (
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
        (
            "bits".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    definition.update_test_field("bits", |field| {
        field.layout = AggregateMemberLayout {
            alignment: None,
            placement: jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
                path: jai_semantic_model::AggregateMemberPath::direct(0),
                overlay: true,
            },
        }
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, record);
    let mut constants = ConstantInterner::new();
    let (value, diagnostics) = jai_semantic_model::parse_constant(b"1.0", &mut constants);
    assert!(diagnostics.is_empty());
    let [named, positional, missing] = [Some("value"), None, Some("missing")].map(|name| {
        constants.intern(ConstantValue::Aggregate {
            ty: record_ty,
            fields: vec![(name.map(str::to_owned), value)],
        })
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert_eq!(
        inspect_type(&emitter, |types| types.ty(record_ty)),
        "{ double }"
    );
    let named = native_initializer(&emitter, named, record_ty, false)
        .map(|(_, value)| value)
        .unwrap();
    let positional = native_initializer(&emitter, positional, record_ty, false)
        .map(|(_, value)| value)
        .unwrap();
    assert_eq!(named, positional);
    assert!(
        named.starts_with("{ double ") && !named.contains(", i64 "),
        "overlay leaked into constant: {named}"
    );
    assert!(matches!(
        native_initializer(&emitter,missing,record_ty,false),
        Err(CodegenError::UnsupportedType { ty, message })
            if ty == record_ty
                && message == "aggregate `OverlayLlvm` has no direct member `missing`"
    ));
}

#[test]
fn scoped_temporaries_restore_private_marks_not_data_or_fixed_locals() {
    use jai_semantic_model::Target;
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let signature = ExecutableSignature {
        parameters: vec![s64],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9202), signature);
    let entry = builder.create_block();
    let count = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let zero = builder.append_constant(entry, s64, zero, None).unwrap();
    let outer = builder
        .append_acquire_temporary(entry, pointer, zero, None)
        .unwrap();
    let inner = builder
        .append_acquire_temporary(entry, pointer, count, None)
        .unwrap();
    let fixed = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, fixed, None).unwrap();
    builder.append_store(entry, fixed, count, None).unwrap();
    builder
        .append_release_temporary(entry, inner, None)
        .unwrap();
    builder
        .append_release_temporary(entry, outer, None)
        .unwrap();
    builder.append_load(entry, fixed, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    for target in Target::ALL {
        let target = FrozenTarget::of(target);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("temporary", &function)])
            .unwrap();
        assert_eq!(
            ir.contains("@__stack_low") && ir.contains("@__stack_high"),
            target.physical() == Target::Wasm64,
            "{ir}"
        );
        assert_eq!(
            ir.matches("@__jai_wasm_stack_floor = linkonce_odr addrspace(1) global i64 0")
                .count(),
            usize::from(target.physical() == Target::Wasm64),
            "{ir}"
        );
        let marks = ir
            .lines()
            .filter_map(|line| {
                line.trim()
                    .split_once(" = call ptr @llvm.stacksave")
                    .map(|(mark, _)| mark)
            })
            .collect::<Vec<_>>();
        assert_eq!(marks.len(), 2, "{ir}");
        let restored = ir
            .lines()
            .filter_map(|line| {
                line.split_once("call void @llvm.stackrestore.p0(ptr ")?
                    .1
                    .split_once(')')
                    .map(|(mark, _)| mark)
            })
            .collect::<Vec<_>>();
        assert_eq!(restored, [marks[1], marks[0]], "{ir}");
        let (entry, scoped) = ir.split_once("call ptr @llvm.stacksave").unwrap();
        assert!(entry.contains("alloca i64, align 8"), "{ir}");
        // A one-byte slot can print with an explicit array length of one.
        let (before, after) = scoped
            .split_once("alloca i8, ")
            .unwrap_or_else(|| panic!("{ir}"));
        assert!(before.contains("br i1"), "constant alloca in entry: {ir}");
        assert!(
            after
                .strip_prefix("i64 1, ")
                .unwrap_or(after)
                .starts_with("align 16"),
            "{ir}"
        );
        assert!(
            after.contains("mul i64")
                && after
                    .lines()
                    .any(|line| line.contains("alloca i8, i64 %") && line.ends_with(", align 16")),
            "{ir}"
        );
    }
}

#[test]
fn crossed_stack_releases_pop_only_retired_extents_on_every_target() {
    use jai_jir::StorageScopeId;
    use jai_semantic_model::Target;
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![s64],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9203), signature);
    let entry = builder.create_block();
    let count = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let a = StorageScopeId(7);
    let b = StorageScopeId(99);
    builder
        .append_acquire_scoped(entry, pointer, a, None)
        .unwrap();
    let pack = builder
        .append_acquire_temporary(entry, pointer, count, None)
        .unwrap();
    builder.append_release_scope(entry, a, None).unwrap();
    builder
        .append_acquire_scoped(entry, pointer, b, None)
        .unwrap();
    builder.append_release_temporary(entry, pack, None).unwrap();
    builder
        .append_acquire_scoped(entry, pointer, a, None)
        .unwrap();
    builder.append_release_scope(entry, b, None).unwrap();
    builder.append_release_scope(entry, a, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    for target in Target::ALL {
        let target = FrozenTarget::of(target);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("crossed", &function)])
            .unwrap();
        assert_eq!(ir.matches("call ptr @llvm.stacksave").count(), 4, "{ir}");
        if target.physical() == Target::Wasm64 {
            assert_eq!(
                ir.matches("load volatile i64, ptr addrspace(1) @__jai_wasm_stack_floor")
                    .count(),
                4,
                "{ir}"
            );
        }
        // Even the pack must use a saved mark from the retired top, not
        // its own original mark, which would also pop the live b extent.
        let restores = ir
            .lines()
            .filter_map(|line| {
                line.split_once("call void @llvm.stackrestore.p0(ptr ")?
                    .1
                    .split_once(')')
                    .map(|(mark, _)| mark)
            })
            .collect::<Vec<_>>();
        assert_eq!(restores.len(), 4, "{ir}");
        for mark in restores {
            assert!(ir.contains(&format!("{mark} = load ptr,")), "{ir}");
        }
    }
}

#[test]
fn retention_alone_requires_a_shared_stack() {
    use jai_jir::StorageScopeId;
    use jai_semantic_model::Target;
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![s64],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9204), signature);
    let entry = builder.create_block();
    let count = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let scope = StorageScopeId(7);
    let outer = builder
        .append_acquire_temporary(entry, pointer, count, None)
        .unwrap();
    let inner = builder
        .append_acquire_temporary(entry, pointer, count, None)
        .unwrap();
    builder
        .append_retain_temporary(entry, inner, scope, None)
        .unwrap();
    builder
        .append_retain_temporary(entry, outer, scope, None)
        .unwrap();
    builder.append_release_scope(entry, scope, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    for target in Target::ALL {
        let target = FrozenTarget::of(target);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("retain", &function)])
            .unwrap();
        assert_eq!(ir.matches("call ptr @llvm.stacksave").count(), 2, "{ir}");
        assert_eq!(
            ir.matches("call void @llvm.stackrestore").count(),
            1,
            "{ir}"
        );
        if target.physical() == Target::Wasm64 {
            assert_eq!(
                ir.matches("load volatile i64, ptr addrspace(1) @__jai_wasm_stack_floor")
                    .count(),
                2,
                "{ir}"
            );
        }
    }
}

#[test]
fn pack_consumers_can_precede_and_follow_their_dominator_in_block_storage() {
    use jai_jir::{StorageScopeId, ValueClass};
    use jai_semantic_model::Target;
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let target = FrozenTarget::of(Target::LinuxX64);
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    for shared in [true, false] {
        let mut b = FunctionBuilder::new(jai_jir::SignatureId(9205), ExecutableSignature {
            parameters: vec![s64, boolean, boolean],
            returns: Vec::new(),
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let entry = b.create_block();
        let keep = b.create_block();
        let skip = b.create_block();
        let acquire = b.create_block();
        let other = b.create_block();
        let late = b.create_block();
        let count = b
            .add_block_parameter(entry, s64, ValueClass::Runtime)
            .unwrap();
        let first = b
            .add_block_parameter(entry, boolean, ValueClass::Runtime)
            .unwrap();
        let second = b
            .add_block_parameter(entry, boolean, ValueClass::Runtime)
            .unwrap();
        b.set_terminator(
            entry,
            Terminator::Branch {
                target: acquire,
                arguments: vec![],
            },
            None,
        )
        .unwrap();
        let outer = b
            .append_acquire_temporary(acquire, pointer, count, None)
            .unwrap();
        let inner = b
            .append_acquire_temporary(acquire, pointer, count, None)
            .unwrap();
        for (block, condition, then_target, else_target) in
            [(acquire, first, keep, other), (other, second, skip, late)]
        {
            b.set_terminator(
                block,
                Terminator::ConditionalBranch {
                    condition,
                    then_target,
                    then_arguments: vec![],
                    else_target,
                    else_arguments: vec![],
                },
                None,
            )
            .unwrap();
        }
        // All three exits use the original marks directly. On the shared
        // path the inner allocation pins the outer.
        for exit in [keep, skip, late] {
            if shared && exit == keep {
                let scope = StorageScopeId(7);
                b.append_retain_temporary(exit, inner, scope, None).unwrap();
                b.append_release_temporary(exit, outer, None).unwrap();
                b.append_release_scope(exit, scope, None).unwrap();
            } else {
                b.append_release_temporary(exit, inner, None).unwrap();
                b.append_release_temporary(exit, outer, None).unwrap();
            }
            b.set_terminator(exit, Terminator::Return { values: vec![] }, None)
                .unwrap();
        }
        let function = b.finish().unwrap();
        let ir = emitter
            .emit_module(&[("forward_marks", &function)])
            .unwrap();
        if !shared {
            assert!(!ir.contains("alloca ptr"), "{ir}");
        }
        assert_eq!(ir.matches("call ptr @llvm.stacksave").count(), 2, "{ir}");
        assert_eq!(
            ir.matches("call void @llvm.stackrestore").count(),
            6,
            "{ir}"
        );
    }
}

#[test]
fn promotion_alone_can_introduce_a_second_owner() {
    use jai_jir::StorageScopeId;
    use jai_semantic_model::Target;
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9206), signature);
    let entry = builder.create_block();

    let a = StorageScopeId(7);
    let b = StorageScopeId(99);
    builder
        .append_acquire_scoped(entry, pointer, a, None)
        .unwrap();
    builder.append_promote_scope(entry, a, b, None).unwrap();
    builder.append_release_scope(entry, a, None).unwrap();
    builder.append_release_scope(entry, b, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    for target in Target::ALL {
        let target = FrozenTarget::of(target);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("promote", &function)])
            .unwrap();
        // A single-scope rewind at the first release would also pop b.
        // Promotion neither reserves another range nor restores SP.
        assert_eq!(ir.matches("call ptr @llvm.stacksave").count(), 1, "{ir}");
        assert_eq!(
            ir.matches("call void @llvm.stackrestore").count(),
            2,
            "{ir}"
        );
        assert!(ir.contains("scope.splice:"), "{ir}");
    }
}

#[test]
fn single_scope_rewinds_only_its_own_allocations() {
    use jai_jir::StorageScopeId;
    use jai_semantic_model::Target;
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9203), signature);
    let entry = builder.create_block();

    let a = StorageScopeId(7);
    let b = StorageScopeId(99);
    builder
        .append_acquire_scoped(entry, pointer, a, None)
        .unwrap();
    // A release need not have an acquisition in this function.
    builder.append_release_scope(entry, b, None).unwrap();
    builder
        .append_acquire_scoped(entry, pointer, a, None)
        .unwrap();
    builder.append_release_scope(entry, a, None).unwrap();
    builder
        .append_acquire_scoped(entry, pointer, a, None)
        .unwrap();
    builder.append_release_scope(entry, a, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    for target in Target::ALL {
        let target = FrozenTarget::of(target);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("single", &function)])
            .unwrap();
        assert_eq!(ir.matches("call ptr @llvm.stacksave").count(), 4, "{ir}");
        if target.physical() == Target::Wasm64 {
            assert_eq!(
                ir.matches("load volatile i64, ptr addrspace(1) @__jai_wasm_stack_floor")
                    .count(),
                3,
                "{ir}"
            );
        }
        let entry = ir
            .lines()
            .find_map(|line| {
                line.trim()
                    .split_once(" = call ptr @llvm.stacksave")
                    .map(|(mark, _)| mark)
            })
            .unwrap();
        assert_eq!(
            ir.matches("call void @llvm.stackrestore").count(),
            2,
            "{ir}"
        );
        assert_eq!(
            ir.matches(&format!("call void @llvm.stackrestore.p0(ptr {entry})"))
                .count(),
            2,
            "{ir}"
        );
    }
}

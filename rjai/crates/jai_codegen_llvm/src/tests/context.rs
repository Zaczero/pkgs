use super::*;

#[test]
fn lowers_context_creation_to_typed_zero_storage() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let context = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Context".into(),
        source_fingerprint: 11,
    });
    let context_ty = types.intern(Type::Aggregate {
        definition: context,
        arguments: Vec::new(),
    });
    let context_pointer = types.intern(Type::Pointer {
        pointee: context_ty,
        typed: true,
    });
    aggregates
        .get_mut(context)
        .unwrap()
        .publish_test_fields(vec![(
            "answer".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, context);
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(13), signature);
    let entry = builder.create_block();
    let _context = builder
        .append_context_create(entry, context_pointer, None)
        .unwrap();
    let result = builder.append_constant(entry, s32, zero, None).unwrap();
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
    .emit_module(&[("context_create", &function)])
    .unwrap();
    assert!(ir.contains("alloca { i32 }, align 4"), "IR: {ir}");
    assert!(
        ir.contains("call void @llvm.memset.inline.p0.i64(ptr %1, i8 0, i64 4, i1 false)"),
        "IR: {ir}"
    );
}

#[test]
fn context_push_returns_the_displaced_cell_without_a_runtime_stack() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let context_definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Context".into(),
        source_fingerprint: 0,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        context_definition,
    );
    let context = types.intern(Type::Aggregate {
        definition: context_definition,
        arguments: Vec::new(),
    });
    let context_pointer = types.intern(Type::Pointer {
        pointee: context,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(14), signature);
    let entry = builder.create_block();
    let context_value = builder
        .append_context_create(entry, context_pointer, None)
        .unwrap();
    let displaced = builder
        .append_context_push(entry, context_value, None)
        .unwrap();
    builder
        .append_context_restore(entry, displaced, None)
        .unwrap();
    let value = builder.append_constant(entry, s32, zero, None).unwrap();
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
    let direct = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("direct", &function)])
    .unwrap();
    assert!(
        direct.contains("@jai_current_context = external thread_local(initialexec) global ptr"),
        "IR: {direct}"
    );
    let check_exchange = |ir: &str| {
        let saved = ir
            .lines()
            .find_map(|line| {
                line.trim()
                    .split_once(" = load ptr, ptr @jai_current_context")
                    .map(|(value, _)| value)
            })
            .unwrap_or_else(|| panic!("missing publication load: {ir}"));
        assert_eq!(
            ir.lines()
                .filter(|line| line.contains("store ptr %")
                    && line.contains("ptr @jai_current_context"))
                .count(),
            2,
            "{ir}"
        );
        assert!(
            ir.contains(&format!("store ptr {saved}, ptr @jai_current_context")),
            "{ir}"
        );
        assert!(
            !ir.contains("@jai_runtime_push_context") && !ir.contains("@jai_runtime_pop_context"),
            "{ir}"
        );
    };
    check_exchange(&direct);

    use jai_semantic_model::{FrozenTarget, Target, TargetDelivery};
    let direct_for = |target: &FrozenTarget| {
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, target)
            .emit_module(&[("direct", &function)])
            .unwrap()
    };
    for physical in [Target::WindowsX64, Target::MacosX64, Target::MacosArm64] {
        let ir = direct_for(&FrozenTarget::of(physical));
        assert!(
            ir.contains("@jai_current_context = external thread_local global ptr"),
            "{ir}"
        );
    }
    for physical in [Target::LinuxX64, Target::LinuxArm64] {
        let target = FrozenTarget::of(physical);
        let library = NativeHostedStartup::context_runtime_only();
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_context_publication(library.context_publication())
            .emit_module(&[("library", &function)])
            .unwrap();
        assert!(
            ir.contains("@jai_current_context = external thread_local global ptr"),
            "{ir}"
        );
    }
    let standalone = FrozenTarget::resolve(
        Target::LinuxX64,
        Some("x86_64-unknown-windows"),
        TargetDelivery::CustomObject,
    )
    .unwrap();
    assert!(!direct_for(&standalone).contains("@jai_current_context"));

    let target = FrozenTarget::of(Target::Wasm64);
    for (startup, storage) in [
        (WasmHostedStartup::new(), "global ptr"),
        (
            WasmHostedStartup::new().with_shared_memory_context(),
            "thread_local(initialexec) global ptr",
        ),
    ] {
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_context_publication(startup.context_publication())
            .emit_module(&[("publish", &function)])
            .unwrap();
        assert!(
            ir.contains(&format!("@jai_current_context = external {storage}")),
            "{ir}"
        );
        check_exchange(&ir);
    }
}

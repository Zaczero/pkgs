use super::*;

#[test]
fn narrow_c_scalars_use_register_extensions_without_storage() {
    use jai_semantic_model::Target;
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let params = [
        PrimitiveType::Bool,
        PrimitiveType::S8,
        PrimitiveType::U16,
        PrimitiveType::U8,
        PrimitiveType::S16,
        PrimitiveType::S32,
        PrimitiveType::Bool,
    ]
    .map(|primitive| types.find(&Type::Primitive(primitive)).unwrap());
    let forward = super::aapcs64_abi::c_forwarder(21200, 21201, "consume", &params, &params[1..2]);
    for target in Target::ALL {
        let (result, args) = match target {
            Target::LinuxX64 | Target::MacosX64 | Target::MacosArm64 | Target::Wasm64 => (
                "signext i8",
                "i1 zeroext %0, i8 signext %1, i16 zeroext %2, i8 zeroext %3, i16 signext %4, i32 %5, i1 zeroext %6",
            ),
            Target::WindowsX64 => (
                "i8",
                "i1 zeroext %0, i8 %1, i16 %2, i8 %3, i16 %4, i32 %5, i1 zeroext %6",
            ),
            Target::LinuxArm64 | Target::WindowsArm64 => {
                ("i8", "i1 %0, i8 %1, i16 %2, i8 %3, i16 %4, i32 %5, i1 %6")
            },
        };
        let target = FrozenTarget::of(target);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("forward", &forward)])
            .unwrap();
        assert!(ir.contains(&format!("{result} @forward({args})")), "{ir}");
        assert!(
            ir.contains(&format!("call {result} @consume({args})")),
            "{ir}"
        );
        assert!(!body_ir(&ir, "forward").contains("alloca "), "{ir}");
    }
}

#[test]
fn wasm_aggregate_piece_preserves_equal_width_integer_carriers() {
    for primitive in [PrimitiveType::S8, PrimitiveType::U8] {
        let mut fixture = OneShortCase::new();
        let byte = fixture.primitive(primitive);
        let ty = fixture.aggregate(AggregateKind::Struct, "Byte", &[("value", byte)]);
        let signature = ExecutableSignature {
            parameters: vec![ty],
            returns: vec![ty],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(0), signature);
        let entry = builder.create_block();
        let value = builder
            .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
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
        let target = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
        let ir = LlvmModuleEmitter::new_with_aggregates(
            &fixture.types,
            &ConstantInterner::new(),
            &fixture.aggregates,
            &target,
        )
        .emit_module(&[("piece", &builder.finish().unwrap())])
        .unwrap();
        assert!(!ir.contains("ext i8 "), "{ir}");
    }
}

#[test]
fn aggregate_parameters_match_vm_values_for_view_resizable_and_string() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let view = types.intern(Type::ArrayView { element: s32 });
    let resizable = types.intern(Type::ResizableArray { element: s32 });
    let string = types.intern(Type::Primitive(PrimitiveType::String));
    let signature = ExecutableSignature {
        parameters: vec![view, resizable, string],
        returns: vec![int],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(2001), signature);
    let entry = builder.create_block();
    let parameters = [view, resizable, string].map(|ty| {
        builder
            .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
            .unwrap()
    });
    let mut counts = Vec::new();
    for (index, ty) in [view, resizable, string].into_iter().enumerate() {
        let place = builder.add_stack_place(ty, 8);
        builder.append_alloc_stack(entry, place, None).unwrap();
        builder
            .append_store(entry, place, parameters[index], None)
            .unwrap();
        counts.push(builder.append_array_count(entry, int, place, None).unwrap());
    }
    let sum = counts
        .into_iter()
        .reduce(|left, right| {
            builder
                .append_binary(
                    entry,
                    int,
                    left,
                    right,
                    BinaryOp::Add,
                    OverflowMode::Checked,
                    None,
                )
                .unwrap()
        })
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let mut constants = ConstantInterner::new();
    let element = constants.intern(ConstantValue::Integer(0.into()));
    let mut backing = |length| {
        let ty = types.intern(Type::FixedArray {
            element: s32,
            length,
        });
        constants.intern(ConstantValue::Aggregate {
            ty,
            fields: vec![(None, element); length as usize],
        })
    };
    let small = backing(7);
    let large = backing(11);
    let arguments = [
        ConstantValue::ArrayDescriptor {
            ty: view,
            data: small,
            count: 7.into(),
            capacity: None,
        },
        ConstantValue::ArrayDescriptor {
            ty: resizable,
            data: large,
            count: 11.into(),
            capacity: Some(19.into()),
        },
        ConstantValue::String(vec![b'x'; 13]),
    ];
    let mut stores = jai_semantic_model::SemanticStoreOwner::new()
        .snapshot()
        .builder();
    stores.types = types;
    stores.constants = constants;
    let stores = stores.finish();
    let program = vm::program(
        stores.clone(),
        &[("aggregate_parameters".into(), function.clone())],
        "aggregate_parameters",
        jai_jir::FrozenSemanticRoots::new([], [small, large], [], []),
    );
    let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
        unreachable!()
    };
    let mut machine = jai_vm::machine::Machine::new().unwrap();
    let values = vm::run(&mut machine, program.clone(), entry, &arguments, None).unwrap();
    let result = values.iter().map(Result::unwrap).collect::<Vec<_>>();
    assert_eq!(result, [31i64.to_le_bytes().as_slice()]);
    let (ir, host) = super::sysv_aggregate_abi::sysv_and_host(|target| {
        let target = FrozenTarget::of(target);
        LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        )
        .object_fixture(
            &[("aggregate_parameters", &function)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap()
    });
    let root = jai_test_support::TestRoot::new(
        "aggregate-parameters-match-vm-values-for-view-resizable-and-string",
    );
    let object = root.join("codegen-llvm-aggregate-params.o");
    std::fs::write(&object, &host.object).unwrap();
    let startup = root.join("codegen-llvm-aggregate-params.c");
    let startup_object = root.join("codegen-llvm-aggregate-params-start.o");
    let executable = root.join(format!(
        "codegen-llvm-aggregate-params{}",
        std::env::consts::EXE_SUFFIX
    ));
    std::fs::write(
        &startup,
        r#"
#include <stdint.h>
struct view { int64_t count; void *data; };
struct allocator { void *proc; void *data; };
struct resize { int64_t count; void *data; int64_t capacity; struct allocator allocator; };
struct string { int64_t count; void *data; };
extern int64_t aggregate_parameters(struct view, struct resize, struct string);
int main(void) {
    return (int)aggregate_parameters(
        (struct view){7, 0},
        (struct resize){11, 0, 19, {0, 0}},
        (struct string){13, 0}
    );
}
"#,
    )
    .unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["-O0", "-c"])
            .arg(&startup)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .arg(&object)
            .arg(&startup_object)
            .arg("-o")
            .arg(&executable)
            .status()
            .unwrap()
            .success()
    );
    let status = Command::new(&executable).status().unwrap();
    assert_eq!(status.code(), Some(31), "IR: {ir}");
    assert!(
        ir.contains("ptr byval({ i64, ptr, i64, { ptr, ptr } }) align 8 %2"),
        "C resizable-array parameter did not use its byval descriptor layout:\n{ir}"
    );
}

#[test]
fn lowers_aggregate_abi_by_register_and_memory_class() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let register_definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "RegisterAggregate".into(),
        source_fingerprint: 6,
    });
    let member_type = types.intern(Type::Primitive(PrimitiveType::S64));
    aggregates
        .get_mut(register_definition)
        .unwrap()
        .publish_test_fields(vec![(
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(member_type),
            Vec::new(),
        )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        register_definition,
    );
    let memory_definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "MemoryAggregate".into(),
        source_fingerprint: 7,
    });
    aggregates
        .get_mut(memory_definition)
        .unwrap()
        .publish_test_fields(
            ["first", "second", "third"]
                .into_iter()
                .map(|name| {
                    (
                        name.into(),
                        jai_semantic_model::test_fixtures::default_field(member_type),
                        Vec::new(),
                    )
                })
                .collect(),
        );
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        memory_definition,
    );
    let register_aggregate = types.intern(Type::Aggregate {
        definition: register_definition,
        arguments: Vec::new(),
    });
    let memory_aggregate = types.intern(Type::Aggregate {
        definition: memory_definition,
        arguments: Vec::new(),
    });
    let constants = ConstantInterner::new();
    let build_function = |signature_id, aggregate| {
        let signature = ExecutableSignature {
            parameters: vec![aggregate],
            returns: Vec::new(),
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(signature_id), signature);
        let entry = builder.create_block();
        builder
            .add_block_parameter(entry, aggregate, jai_jir::ValueClass::Runtime)
            .unwrap();
        builder
            .set_terminator(entry, jai_jir::Terminator::Unreachable, None)
            .unwrap();
        builder.finish().unwrap()
    };
    let register_function = build_function(6, register_aggregate);
    let memory_function = build_function(7, memory_aggregate);
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[
        ("aggregate_register", &register_function),
        ("aggregate_memory", &memory_function),
    ])
    .unwrap();
    assert!(
        ir.lines().any(|line| {
            line.starts_with("define void @aggregate_register(i64 %0) #") && line.ends_with(" {")
        }),
        "register-class aggregate signature changed:\n{ir}"
    );
    assert!(
        ir.lines().any(|line| {
            line.starts_with(
                "define void @aggregate_memory(ptr byval({ i64, i64, i64 }) align 8 %0) #",
            ) && line.ends_with(" {")
        }),
        "memory-class aggregate signature changed:\n{ir}"
    );
    assert!(
        !ir.contains("nobuiltin"),
        "JIR definitions must be available to interprocedural analysis:\n{ir}"
    );
}

#[test]
fn lowers_layout_preserving_small_struct_abi_and_verifies_it() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Pair".into(),
        source_fingerprint: 10,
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
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![pair_ty],
        returns: vec![pair_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9), signature);
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![parameter],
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
        &[("pair_identity", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();

    assert!(
        ir.contains("define void @pair_identity(ptr noalias noundef align 4 dereferenceable(4) %0, ptr noalias noundef writeonly align 4 captures(none) dereferenceable(4) %1)"),
        "{ir}"
    );
    assert!(ir.contains("load { i32 }, ptr %0, align 4"), "{ir}");
    assert!(ir.contains("store { i32 } %2, ptr %1, align 4"), "{ir}");
    assert!(!ir.contains("byval(") && !ir.contains("sret("), "{ir}");
    let win64 = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64),
    )
    .emit_module(&[("pair_identity", &function)])
    .unwrap();
    assert!(
        win64.contains("define void @pair_identity(ptr noalias noundef align 4 dereferenceable(4) %0, ptr noalias noundef writeonly align 4 captures(none) dereferenceable(4) %1)"),
        "{win64}"
    );
    let root = jai_test_support::TestRoot::new("codegen-llvm-pair");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
    assert!(object.is_file());
}

#[test]
fn jai_aggregate_identity_preserves_values_across_snapshot_and_result_storage() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "IdentityPair".into(),
        source_fingerprint: 57301,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(
        ["first", "second"]
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    jai_semantic_model::test_fixtures::default_field(u64_ty),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    let signature = ExecutableSignature {
        parameters: vec![pair_ty],
        returns: vec![pair_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };

    let callee_signature = jai_jir::SignatureId(57301);
    let mut callee_builder = FunctionBuilder::new(callee_signature, signature.clone());
    let callee_entry = callee_builder.create_block();
    let callee_parameter = callee_builder
        .add_block_parameter(callee_entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    callee_builder
        .set_terminator(
            callee_entry,
            Terminator::Return {
                values: vec![callee_parameter],
            },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();

    let mut caller_builder = FunctionBuilder::new(jai_jir::SignatureId(57302), signature.clone());
    caller_builder.register_signature(callee_signature, signature);
    let caller_entry = caller_builder.create_block();
    let caller_parameter = caller_builder
        .add_block_parameter(caller_entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = caller_builder
        .append_call(
            caller_entry,
            jai_jir::Callee::Direct {
                symbol: "identity".into(),
                signature: callee_signature,
            },
            vec![caller_parameter],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .pop()
        .unwrap();
    caller_builder
        .set_terminator(
            caller_entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();

    let constants = ConstantInterner::new();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("identity", &callee), ("relay", &caller)])
    .unwrap();

    let relay = ir
        .split("define void @relay")
        .nth(1)
        .unwrap()
        .split("\n}\n")
        .next()
        .unwrap();
    assert!(
        ir.contains("define void @identity(ptr noalias noundef align 8 dereferenceable(16) %0, ptr noalias noundef writeonly align 8 captures(none) dereferenceable(16) %1)"),
        "{ir}"
    );
    assert!(ir.contains("load { i64, i64 }, ptr %0, align 8"), "{ir}");
    assert!(
        ir.contains("store { i64, i64 } %2, ptr %1, align 8"),
        "{ir}"
    );
    assert!(
        relay.matches("alloca { i64, i64 }, align 8").count() == 2,
        "{relay}"
    );
    assert!(relay.contains("call void @identity(ptr %2"), "{relay}");
    assert!(relay.contains("load { i64, i64 }, ptr %3"), "{relay}");
    assert!(!ir.contains("byval(") && !ir.contains("sret("), "{ir}");
}

#[test]
fn canonical_parameter_carriers_use_typed_source_fragments() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();

    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "CarrierPair".into(),
        source_fingerprint: 57311,
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(
        ["first", "second"]
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    jai_semantic_model::test_fixtures::default_field(u64_ty),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });

    let padded = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PaddedCarrier".into(),
        source_fingerprint: 57312,
    });
    aggregates
        .get_mut(padded)
        .unwrap()
        .publish_test_fields(vec![
            (
                "word".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
            (
                "tail".into(),
                jai_semantic_model::test_fixtures::default_field(u8_ty),
                Vec::new(),
            ),
        ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, padded);
    let padded_ty = types.intern(Type::Aggregate {
        definition: padded,
        arguments: Vec::new(),
    });

    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "UnionCarrier".into(),
        source_fingerprint: 57313,
    });
    aggregates.get_mut(union).unwrap().publish_test_fields(vec![
        (
            "pair".into(),
            jai_semantic_model::test_fixtures::default_field(pair_ty),
            Vec::new(),
        ),
        (
            "word".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });

    // Keep an ordinary packed LLVM struct separate from overlapping storage.
    // Both have a physically unaligned u32 and require the SysV memory class.
    let mut unaligned = |name: &str, fingerprint, overlap| {
        let id = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        let definition = aggregates.get_mut(id).unwrap();
        definition.no_padding = true;
        let field = |name: &str, ty| {
            (
                name.into(),
                jai_semantic_model::test_fixtures::default_field(ty),
                Vec::new(),
            )
        };
        let mut fields = vec![field("first", u8_ty)];
        if overlap {
            fields.push(field("anchor", u8_ty));
        }
        fields.push(field("value", u32_ty));
        definition.publish_test_fields(fields);
        if overlap {
            definition.update_test_field("anchor", |field| field.layout.alignment = Some(2));
            definition.update_test_field("value", |field| {
                field.layout.placement =
                    jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
                        path: jai_semantic_model::AggregateMemberPath::direct(1),
                        overlay: false,
                    };
            });
        }
        jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, id);
        types.intern(Type::Aggregate {
            definition: id,
            arguments: Vec::new(),
        })
    };
    let packed_ty = unaligned("PackedCarrier", 57314, false);
    let placed_ty = unaligned("PlacedCarrier", 57316, true);

    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let c_plan = |ty| {
        let parameters = [ty];
        let signature =
            jai_abi::AbiSignature::c(&parameters, &[], jai_abi::CResultPolicy::Default).unwrap();
        jai_abi::plan_abi(&types, &aggregates, *target.semantic(), &signature).unwrap()
    };
    let pair_plan = c_plan(pair_ty);
    let crate::abi_plan::LoweredAbiParameter::Direct(pair_carriers) = emitter
        .lower_abi_parameter(&pair_plan.canonical().parameters()[0])
        .unwrap()
    else {
        panic!("two-word pair should have direct ABI carriers");
    };
    assert_eq!(
        pair_carriers
            .iter()
            .map(|carrier| inspect_type(&emitter, |types| crate::abi::carrier_type(types, carrier)))
            .collect::<Vec<_>>(),
        vec!["i64", "i64"]
    );
    for (index, carrier) in pair_carriers.iter().enumerate() {
        let crate::abi_plan::AbiParameterCarrier::Scalar(piece) = carrier else {
            panic!("integer pair carrier should map one source piece");
        };
        let [fragment] = piece.source_fragments() else {
            panic!("integer pair piece should map one source fragment");
        };
        assert_eq!(fragment.source().offset().get(), index as u64 * 8);
        assert_eq!(fragment.source().size().get(), 8);
        assert_eq!(fragment.carrier_offset().get(), 0);
    }

    let padded_plan = c_plan(padded_ty);
    let crate::abi_plan::LoweredAbiParameter::Direct(padded_carriers) = emitter
        .lower_abi_parameter(&padded_plan.canonical().parameters()[0])
        .unwrap()
    else {
        panic!("register-classified padded aggregate should have direct carriers");
    };
    let mut initialized_ranges = padded_carriers
        .iter()
        .flat_map(|carrier| {
            let crate::abi_plan::AbiParameterCarrier::Scalar(piece) = carrier else {
                panic!("padded integer pair should map one scalar per carrier");
            };
            piece.source_fragments()
        })
        .map(|fragment| {
            (
                fragment.source().offset().get(),
                fragment.source().size().get(),
            )
        })
        .collect::<Vec<_>>();
    initialized_ranges.sort_unstable();
    assert_eq!(initialized_ranges, vec![(0, 8), (8, 1)]);

    let union_plan = c_plan(union_ty);
    assert!(matches!(
        emitter
            .lower_abi_parameter(&union_plan.canonical().parameters()[0])
            .unwrap(),
        crate::abi_plan::LoweredAbiParameter::Direct(_)
    ));

    for (ty, expected_storage) in [(packed_ty, "<{ i8, i32 }>"), (placed_ty, "{ [6 x i8] }")] {
        assert_eq!(
            inspect_type(&emitter, |types| types.ty(ty)),
            expected_storage
        );
        let plan = c_plan(ty);
        assert!(
            matches!(
                emitter
                    .lower_abi_parameter(&plan.canonical().parameters()[0])
                    .unwrap(),
                crate::abi_plan::LoweredAbiParameter::Memory {
                    passing: crate::abi_plan::MemoryParameterPassing::ByVal,
                    ..
                }
            ),
            "SysV must pass {expected_storage} through memory"
        );
    }

    let mut pressure_parameters = vec![u64_ty; 6];
    pressure_parameters.push(pair_ty);
    let pressure_signature =
        jai_abi::AbiSignature::c(&pressure_parameters, &[], jai_abi::CResultPolicy::Default)
            .unwrap();
    let pressure_plan =
        jai_abi::plan_abi(&types, &aggregates, *target.semantic(), &pressure_signature).unwrap();
    assert!(
        matches!(
            emitter
                .lower_abi_parameter(&pressure_plan.canonical().parameters()[6])
                .unwrap(),
            crate::abi_plan::LoweredAbiParameter::Memory {
                passing: crate::abi_plan::MemoryParameterPassing::ByVal,
                ..
            }
        ),
        "register-exhausted aggregates remain one by-value memory argument"
    );
}

#[test]
fn raw_byte_observed_register_aggregate_keeps_its_storage_backing() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "RawObservedPair".into(),
        source_fingerprint: 57315,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(
        ["first", "second"]
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    jai_semantic_model::test_fixtures::default_field(u64_ty),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);

    let signature = ExecutableSignature {
        parameters: vec![pair_ty],
        returns: vec![pair_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(57315), signature);
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .append_cast(entry, u128_ty, parameter, CastKind::Reinterpret, None)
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
    let function = builder.finish().unwrap();
    let constants = ConstantInterner::new();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_bulk_memory(true)
    .emit_module(&[("raw_observed_identity", &function)])
    .unwrap();
    assert!(
        ir.contains("alloca [16 x i8], align 16"),
        "raw-byte observation lost its canonical backing storage:\n{ir}"
    );
    assert!(
        ir.contains("call void @llvm.memcpy.p0.p0.i64")
            && ir.contains("i64 16, i1 false)")
            && ir.contains("load i128"),
        "raw-byte observation no longer copies the exact aggregate bytes:\n{ir}"
    );
    assert!(
        !ir.contains("insertvalue { i64, i64 } undef, i64 %__jai_param0_0, 0"),
        "byte-observed ABI input incorrectly used direct field transport:\n{ir}"
    );
}

#[test]
fn raw_byte_observed_c_aggregate_call_result_uses_selected_abi_carrier() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let mut aggregates = AggregateStore::new();
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "ObservedCallPair".into(),
        source_fingerprint: 57316,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(
        ["first", "second"]
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    jai_semantic_model::test_fixtures::default_field(u64_ty),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, pair);
    let pair_signature = ExecutableSignature {
        parameters: vec![pair_ty],
        returns: vec![pair_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let callee_signature = jai_jir::SignatureId(57316);
    let mut callee_builder = FunctionBuilder::new(callee_signature, pair_signature.clone());
    let callee_entry = callee_builder.create_block();
    let parameter = callee_builder
        .add_block_parameter(callee_entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    callee_builder
        .set_terminator(
            callee_entry,
            Terminator::Return {
                values: vec![parameter],
            },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();

    let caller_signature = ExecutableSignature {
        parameters: vec![pair_ty],
        returns: vec![u64_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        ..pair_signature.clone()
    };
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let mut caller_builder = FunctionBuilder::new(jai_jir::SignatureId(57317), caller_signature);
    caller_builder.register_signature(callee_signature, pair_signature);
    let caller_entry = caller_builder.create_block();
    let parameter = caller_builder
        .add_block_parameter(caller_entry, pair_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = caller_builder
        .append_call(
            caller_entry,
            jai_jir::Callee::Direct {
                symbol: "observed_identity".into(),
                signature: callee_signature,
            },
            vec![parameter],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .pop()
        .unwrap();
    caller_builder
        .append_cast(caller_entry, u128_ty, result, CastKind::Reinterpret, None)
        .unwrap();
    let zero = caller_builder
        .append_constant(caller_entry, u64_ty, zero, None)
        .unwrap();
    caller_builder
        .set_terminator(
            caller_entry,
            Terminator::Return { values: vec![zero] },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[
        ("observed_identity", &callee),
        ("observe_call_result", &caller),
    ])
    .unwrap();
    assert!(
        ir.contains("alloca [16 x i8], align 16"),
        "byte-observed call result skipped its representation backing:\n{ir}"
    );
    assert!(
        ir.contains("call { i64, i64 } @observed_identity(")
            && ir.contains("store { i64, i64 }")
            && ir.contains("load i128"),
        "byte-observed call result no longer preserves exact representation bytes:\n{ir}"
    );
}

#[test]
fn lowers_partial_trailing_aggregate_eightbyte_to_its_real_width() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut aggregates = AggregateStore::new();
    let tail = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "TrailingWord".into(),
        source_fingerprint: 11,
    });
    let tail_ty = types.intern(Type::Aggregate {
        definition: tail,
        arguments: Vec::new(),
    });
    aggregates.get_mut(tail).unwrap().publish_test_fields(vec![
        (
            "head".into(),
            jai_semantic_model::test_fixtures::default_field(s64),
            Vec::new(),
        ),
        (
            "tail".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, tail);
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![tail_ty],
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(10), signature);
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, tail_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(tail_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, parameter, None).unwrap();
    let member = builder
        .append_project_member(
            entry,
            place,
            jai_jir::MemberProjection::new("tail", s32, 8),
            None,
        )
        .unwrap();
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("trailing_word", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();

    assert!(
        ir.contains("define void @trailing_word(ptr noalias noundef align 8 dereferenceable(16) %0, ptr noalias noundef writeonly align 4 captures(none) dereferenceable(4) %1)"),
        "{ir}"
    );
    assert!(ir.contains("load { i64, i32, [4 x i8] }, ptr %0"), "{ir}");
    assert!(
        ir.contains("getelementptr inbounds i8, ptr %0, i64 8")
            && ir.contains("load i32, ptr %3, align 8")
            && ir.contains("store i32")
            && ir.contains("ptr %1, align 4"),
        "{ir}"
    );
    assert!(!ir.contains("byval(") && !ir.contains("sret("), "{ir}");
    let root = jai_test_support::TestRoot::new("codegen-llvm-trailing-word");
    let object = root.join("trailing-word.o");
    std::fs::write(&object, &ir.object).unwrap();
}

#[test]
fn lowers_jai_aggregate_return_through_separate_trailing_storage() {
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut aggregates = AggregateStore::new();
    let aggregate = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "LargeReturn".into(),
        source_fingerprint: 32,
    });
    let large_ty = types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(aggregate)
        .unwrap()
        .publish_test_fields(vec![
            (
                "first".into(),
                jai_semantic_model::test_fixtures::default_field(s64),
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
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, aggregate);
    let mut constants = ConstantInterner::new();
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let two = constants.intern(ConstantValue::Integer(2.into()));
    let three = constants.intern(ConstantValue::Integer(3.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![large_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(33), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(large_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    for (index, (field, constant)) in [("first", one), ("second", two), ("third", three)]
        .into_iter()
        .enumerate()
    {
        let member = builder
            .append_project_member(
                entry,
                place,
                jai_jir::MemberProjection::new(field, s64, index as u64 * 8).layout(
                    8,
                    LayoutFieldRole::Physical {
                        overlay_group: None,
                    },
                ),
                None,
            )
            .unwrap();
        let value = builder.append_constant(entry, s64, constant, None).unwrap();
        builder.append_store(entry, member, value, None).unwrap();
    }
    let value = builder.append_load(entry, place, None).unwrap();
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
    let identity_signature = ExecutableSignature {
        parameters: vec![large_ty],
        returns: vec![large_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut identity_builder =
        FunctionBuilder::new(jai_jir::SignatureId(35), identity_signature.clone());
    let identity_entry = identity_builder.create_block();
    let identity_parameter = identity_builder
        .add_block_parameter(identity_entry, large_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    identity_builder
        .set_terminator(
            identity_entry,
            jai_jir::Terminator::Return {
                values: vec![identity_parameter],
            },
            None,
        )
        .unwrap();
    let identity = identity_builder.finish().unwrap();
    let mut forward_builder = FunctionBuilder::new(
        jai_jir::SignatureId(34),
        function.signatures[&jai_jir::SignatureId(33)].clone(),
    );
    forward_builder.register_signature(
        jai_jir::SignatureId(33),
        function.signatures[&jai_jir::SignatureId(33)].clone(),
    );
    forward_builder.register_signature(jai_jir::SignatureId(35), identity_signature);
    let forward_entry = forward_builder.create_block();
    let returned = forward_builder
        .append_call(
            forward_entry,
            Callee::Direct {
                symbol: "large_return".into(),
                signature: jai_jir::SignatureId(33),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let forwarded = forward_builder
        .append_call(
            forward_entry,
            Callee::Direct {
                symbol: "large_identity".into(),
                signature: jai_jir::SignatureId(35),
            },
            vec![returned],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    forward_builder
        .set_terminator(
            forward_entry,
            jai_jir::Terminator::Return { values: forwarded },
            None,
        )
        .unwrap();
    let forward = forward_builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    )
    .object_fixture(
        &[
            ("large_return", &function),
            ("large_identity", &identity),
            ("large_forward", &forward),
        ],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(
        ir.contains("define void @large_return(ptr noalias noundef"),
        "IR: {ir}"
    );
    assert!(
        ir.contains("define void @large_identity(ptr noalias noundef"),
        "IR: {ir}"
    );
    assert!(
        ir.contains("define void @large_forward(ptr noalias noundef"),
        "IR: {ir}"
    );
    assert!(ir.contains("call void @large_return(ptr %1"), "IR: {ir}");
    assert!(ir.contains("call void @large_identity(ptr %2"), "IR: {ir}");
    assert!(ir.contains("store { i64, i64, i64 }"), "IR: {ir}");
    assert!(!ir.contains("sret(") && !ir.contains("byval("), "{ir}");
    super::sysv_aggregate_abi::assert_c_checks(
        &ir,
        "extern void large_forward(int64_t *); static int64_t result[3];",
        &[
            "(large_forward(result), result[0] == 1)",
            "result[1] == 2",
            "result[2] == 3",
        ],
    );
}

#[test]
fn jai_multi_result_forwarding_uses_distinct_typed_destinations_after_context() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Triple :: struct { first, second, third: s32; }\npacked :: () -> (Triple, string, string, bool) { return Triple.{10, 20, 30}, \"stdout\", \"stderr\", true; }\nforward :: () -> (Triple, string, string, bool) { return packed(); }";
        let program =
            SourceProgram::build(source, &["forward"], jai_semantic_model::Target::LinuxX64);
        let packed = program.body("packed");
        let forward = program.body("forward");
        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let analysis_interners = program.image();
        let signature = packed.signatures.get(&packed.signature).unwrap();
        let plan = jai_abi::plan_abi(
            analysis_interners.types(),
            analysis_interners.aggregates(),
            *target.semantic(),
            &jai_abi::AbiSignature::new(
                &signature.parameters,
                &signature.returns,
                jai_semantic_model::CallingConvention::Jai,
                signature.has_context(),
            )
            .variadic(signature.variadic),
        )
        .unwrap();

        let canonical = plan.canonical();
        let jai_abi::ReturnTransport::JaiOutputSlots(slots) = canonical.return_transport() else {
            panic!("expected Jai output slots, got {canonical:?}");
        };
        assert_eq!(
            canonical.context(),
            Some(jai_abi::TypedAbiLocation::Register(
                jai_abi::AbiPhysicalRegister::SysVGpr(jai_abi::SysVGpr::new(0).unwrap())
            ))
        );
        assert_eq!(
            canonical
                .returns()
                .iter()
                .map(|value| (value.layout().size(), value.layout().alignment().get()))
                .collect::<Vec<_>>(),
            vec![(12, 4), (16, 8), (16, 8), (1, 1)]
        );
        for (index, slot) in slots.slots().iter().enumerate() {
            assert_eq!(
                slot.pointer(),
                jai_abi::TypedAbiLocation::Register(jai_abi::AbiPhysicalRegister::SysVGpr(
                    jai_abi::SysVGpr::new(index as u8 + 1).unwrap()
                ))
            );
        }
        let ir = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &target,
        )
        .emit_module(&[("packed", packed), ("forward", forward)])
        .unwrap();

        let header = ir
            .lines()
            .find(|line| line.starts_with("define void @packed("))
            .unwrap();
        assert_eq!(
            header
                .matches("ptr noalias noundef writeonly align ")
                .count(),
            4,
            "{header}"
        );
        let context = header.split(',').next().unwrap();
        assert!(
            context.contains("%0") && !context.contains("noalias"),
            "{context}"
        );
        for (index, ty, align) in [
            (0, "{ i32, i32, i32 }", 4),
            (1, "{ i64, ptr }", 8),
            (2, "{ i64, ptr }", 8),
            (3, "i8", 1),
        ] {
            assert!(
                ir.lines().any(
                    |line| line.contains(&format!("ptr %{}, align {align}", index + 1))
                        && line.contains(&format!("store {ty}"))
                ),
                "{ir}"
            );
            assert!(
                ir.lines()
                    .any(|line| line
                        .contains(&format!("load {ty}, ptr %{}, align {align}", index + 5))),
                "{ir}"
            );
        }
        assert!(!ir.contains("sret(") && !ir.contains("byval("), "{ir}");
    });
}

fn body_ir<'a>(ir: &'a str, symbol: &str) -> &'a str {
    let header = ir
        .lines()
        .find(|line| line.starts_with("define ") && line.contains(&format!("@{symbol}(")))
        .unwrap();
    ir.split_once(header)
        .unwrap()
        .1
        .split_once("\n}")
        .unwrap()
        .0
}

/// Every payload cell uses its own source alignment, including alignment below
/// and above pointer alignment; result destinations do not share a carrier.
#[test]
fn every_jai_output_access_uses_its_own_source_result_alignment() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Bytes :: struct { c: [32] u8; }\nWide :: struct { a: s64 #align 16; b: s64 #align 16; c: s64 #align 16; }\ntriple :: () -> (u8, u8, u8) { return 1, 2, 3; }\nbytes :: () -> Bytes { value: Bytes; return value; }\nwide :: () -> Wide { value: Wide; return value; }\nforward :: () -> u8 { a, b, c := triple(); x := bytes(); y := wide(); return c; }";
        let program =
            SourceProgram::build(source, &["forward"], jai_semantic_model::Target::LinuxX64);
        let symbols = ["triple", "bytes", "wide"].map(|name| program.symbol(name).to_owned());
        let functions = ["triple", "bytes", "wide", "forward"]
            .into_iter()
            .enumerate()
            .map(|(index, name)| {
                (
                    symbols.get(index).map_or("forward", String::as_str),
                    program.body(name),
                )
            })
            .collect::<Vec<_>>();
        let analysis_interners = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        )
        .with_bulk_memory(true)
        .emit_module(&functions)
        .unwrap();
        let caller = body_ir(&ir, "forward");
        for (symbol, align) in symbols.iter().zip([1, 1, 16]) {
            let body = body_ir(&ir, symbol);
            let call = caller
                .lines()
                .find(|line| line.contains(&format!("call void @{symbol}(")))
                .unwrap();
            let slots: Vec<_> = call
                .split("ptr ")
                .skip(2)
                .map(|p| p.split([',', ')']).next().unwrap())
                .collect();
            assert_eq!(
                slots.len(),
                if symbol == &symbols[0] { 3 } else { 1 },
                "{call}"
            );
            for (i, slot) in slots.iter().enumerate() {
                assert!(
                    caller.contains(&format!("{slot} = alloca "))
                        && caller
                            .lines()
                            .any(|line| line.contains(&format!("{slot} = alloca "))
                                && line.ends_with(&format!("align {align}"))),
                    "wrong caller result storage: {caller}"
                );
                let output = format!("ptr %{}", i + 1);
                assert!(
                    body.lines().any(|line| line.contains(&output)
                        && ((line.trim_start().starts_with("store ")
                            && line.ends_with(&format!("align {align}")))
                            || (line.contains("call void @llvm.memcpy.")
                                && line.contains("i64 48")))),
                    "wrong payload access: {body}"
                );
            }
        }
    });
}

#[test]
fn loaded_arguments_keep_one_snapshot_before_intervening_writes() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"
            Tile :: struct { data: [64]int; }
            Triple :: struct { a, b, c: int; }
            last :: (t: Triple) -> int #no_context { return t.c; }
            small :: (p: *Triple) -> int #no_context { return last(p.*); }
            update :: (p: *Tile) -> int #no_context { p.data[0] = 23; return 42; }
            consume :: (t: Tile, expected: int) -> bool #no_context { return t.data[0] == expected; }
            forward :: (p: *Tile) -> bool #no_context { return consume(p.*, update(p)); }
        ";
        let target = jai_semantic_model::Target::LinuxX64;
        let program = SourceProgram::build(source, &["forward", "small"], target);
        let image = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &jai_semantic_model::FrozenTarget::of(target),
        )
        .with_bulk_memory(true)
        .emit_module(&[
            (program.symbol("last"), program.body("last")),
            ("small", program.body("small")),
            (program.symbol("consume"), program.body("consume")),
            (program.symbol("update"), program.body("update")),
            ("forward", program.body("forward")),
        ])
        .unwrap();
        let body = body_ir(&ir, "forward");
        assert_eq!(body.matches("i64 512, i1 false").count(), 1, "{body}");
        let copy = body.find("call void @llvm.memcpy.p0.p0.i64").unwrap();
        let update = body.find(program.symbol("update")).unwrap();
        let consume = body.find(program.symbol("consume")).unwrap();
        assert!(copy < update && update < consume, "{body}");
        let small = body_ir(&ir, "small");
        assert_eq!(
            small.matches("alloca { i64, i64, i64 }").count(),
            1,
            "{small}"
        );
        assert_eq!(small.matches("i64 24, i1 false").count(), 1, "{small}");
    });
}

#[test]
fn restores_call_stack_after_by_value_aggregate_in_loop() {
    jai_base::run_on_compiler_stack(|| {
        jai_test_support::require_llvm_tools(&["clang"]);
        let program = SourceProgram::build(b"identity :: (value: [32] s64) -> s32 #no_context { return 1; }\nmain :: () -> s32 #no_context { value: [32] s64; count: s32 = 100000; sum: s32 = 0; while count > 0 { sum = sum + identity(value); count = count - 1; } return sum; }\n", &[], jai_semantic_model::Target::HOST);
        let main = program.body("main");
        let identity = program.body("identity");
        let identity_symbol = main
            .instructions
            .iter()
            .find_map(|instruction| match &instruction.kind {
                InstructionKind::Call {
                    callee: Callee::Direct { symbol, .. },
                    ..
                } => Some(symbol.clone()),
                _ => None,
            })
            .expect("loop regression must contain the identity call");
        let analysis_interners = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
        )
        .object_fixture(
            &[(&identity_symbol, identity), ("run_loop", main)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();
        assert!(
            ir.contains("alloca [32 x i64]"),
            "by-value call must use entry-block storage: {ir}"
        );
        assert!(
            !ir.contains("@llvm.stacksave"),
            "by-value calls must not dynamically grow the stack: {ir}"
        );

        super::sysv_aggregate_abi::assert_c_checks(
            &ir,
            "extern void run_loop(int32_t *); static int32_t result;",
            &["(run_loop(&result), result == 100000)"],
        );
    });
}

#[test]
fn lowers_c_variadic_calls_with_typed_sse_arguments() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let mut constants = ConstantInterner::new();
    let fixed = constants.intern(ConstantValue::Integer(5.into()));
    let (floating, diagnostics) = jai_semantic_model::parse_constant(b"2.5", &mut constants);
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.severity() != jai_base::Severity::Error)
    );
    let extra = constants.intern(ConstantValue::Integer(3.into()));
    let c_signature = ExecutableSignature {
        parameters: vec![s32],
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    };
    let caller_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(36), caller_signature);
    builder.register_signature(jai_jir::SignatureId(37), c_signature);
    let entry = builder.create_block();
    let fixed_value = builder.append_constant(entry, s32, fixed, None).unwrap();
    let floating_value = builder
        .append_constant(entry, f32_ty, floating, None)
        .unwrap();
    let extra_value = builder.append_constant(entry, u8_ty, extra, None).unwrap();
    let floating_value = builder
        .append_cast(entry, f64_ty, floating_value, CastKind::Numeric, None)
        .unwrap();
    let extra_value = builder
        .append_cast(entry, s32, extra_value, CastKind::Numeric, None)
        .unwrap();
    let result = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "sum_variadic".into(),
                signature: jai_jir::SignatureId(37),
            },
            vec![fixed_value, floating_value, extra_value],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, jai_jir::Terminator::Return { values: result }, None)
        .unwrap();
    let caller = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &AggregateStore::new(),
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    )
    .object_fixture(
        &[("variadic_caller", &caller)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(
        ir.contains("declare i32 @sum_variadic(i32, ...)"),
        "IR: {ir}"
    );
    // Decimal float constants lower via bitcast; the selected JIR cast widens
    // that float operand before the C call.
    assert!(
        ir.contains("call i32 (i32, ...) @sum_variadic(i32 5, double 2.500000e+00, i32 3)"),
        "promoted varargs: {ir}"
    );
    super::sysv_aggregate_abi::assert_c_checks(
        &ir,
        r#"
#include <stdarg.h>
int sum_variadic(int fixed, ...) {
    va_list ap;
    va_start(ap, fixed);
    double value = va_arg(ap, double);
    int extra = va_arg(ap, int);
    va_end(ap);
    return fixed + (int)value + extra;
}
extern void variadic_caller(int32_t *);
static int32_t result;
"#,
        &["(variadic_caller(&result), result == 10)"],
    );
}

/// Arguments that meet one register fewer than they need, run against clang in
/// both directions: C calls `jai_member_plus_last`, a Jai definition, and
/// `jai_call_c`, a Jai caller, passes the C global `one_short_value` to the C
/// definition `c_member_plus_last`. SysV passes such an aggregate whole on the
/// stack and leaves the free register to the scalar after it.
struct OneShortCase {
    types: TypeInterner,
    aggregates: AggregateStore,
    next_fingerprint: u64,
}

/// The C half of a `OneShortCase`: the types, `one_short_value`,
/// `c_member_plus_last` and the Jai prototypes, then the C spelling of the
/// prefix arguments, the trailing scalar and the expected result.
struct OneShortC<'a> {
    declarations: &'a str,
    arguments: &'a str,
    last: &'a str,
    expected: &'a str,
}

impl OneShortCase {
    fn new() -> Self {
        Self {
            types: TypeInterner::new(),
            aggregates: AggregateStore::new(),
            next_fingerprint: 1,
        }
    }

    fn primitive(&mut self, primitive: PrimitiveType) -> TypeId {
        self.types.intern(Type::Primitive(primitive))
    }

    fn aggregate(&mut self, kind: AggregateKind, name: &str, members: &[(&str, TypeId)]) -> TypeId {
        let definition = self.aggregates.declare(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: self.next_fingerprint,
        });
        self.next_fingerprint += 1;
        self.aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(
                members
                    .iter()
                    .map(|&(name, ty)| {
                        (
                            name.into(),
                            jai_semantic_model::test_fixtures::default_field(ty),
                            Vec::new(),
                        )
                    })
                    .collect(),
            );
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut self.aggregates,
            definition,
        );
        self.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    }

    /// Emits both Jai functions over `prefix ++ [aggregate, last]`, where
    /// `last` has the type of the aggregate's `member` at byte `offset`, and
    /// runs the C side against them.
    fn assert_matches_clang(
        &self,
        prefix: &[TypeId],
        aggregate: TypeId,
        (member, member_ty, offset): (&str, TypeId, u64),
        c: OneShortC<'_>,
    ) {
        let OneShortC {
            declarations,
            arguments,
            last,
            expected,
        } = c;
        let signature = |parameters: Vec<TypeId>| ExecutableSignature {
            parameters,
            returns: vec![member_ty],
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let full = [prefix, &[aggregate, member_ty]].concat();

        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1), signature(full.clone()));
        let entry = builder.create_block();
        let values = full
            .iter()
            .map(|&ty| {
                builder
                    .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let [.., value, last_value] = values[..] else {
            unreachable!("an aggregate and a trailing scalar");
        };
        let place = builder.add_stack_place(aggregate, 8);
        builder.append_alloc_stack(entry, place, None).unwrap();
        builder.append_store(entry, place, value, None).unwrap();
        let member_place = builder
            .append_project_member(
                entry,
                place,
                jai_jir::MemberProjection::new(member.to_owned(), member_ty, offset),
                None,
            )
            .unwrap();
        let member_value = builder.append_load(entry, member_place, None).unwrap();
        let sum = builder
            .append_binary(
                entry,
                member_ty,
                member_value,
                last_value,
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
            .unwrap();
        let definition = builder.finish().unwrap();

        let callee = jai_jir::SignatureId(3);
        let mut builder = FunctionBuilder::new(
            jai_jir::SignatureId(2),
            signature([prefix, &[member_ty]].concat()),
        );
        builder.register_signature(callee, signature(full));
        let entry = builder.create_block();
        let mut arguments_values = prefix
            .iter()
            .chain([&member_ty])
            .map(|&ty| {
                builder
                    .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let global = builder.add_external_place(aggregate, 8, "one_short_value", None);
        let loaded = builder.append_load(entry, global, None).unwrap();
        arguments_values.insert(prefix.len(), loaded);
        let results = builder
            .append_call(
                entry,
                Callee::Direct {
                    symbol: "c_member_plus_last".into(),
                    signature: callee,
                },
                arguments_values,
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values: results }, None)
            .unwrap();
        let caller = builder.finish().unwrap();

        let constants = ConstantInterner::new();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            &self.types,
            &constants,
            &self.aggregates,
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
        )
        .object_fixture(
            &[
                ("jai_member_plus_last", &definition),
                ("jai_call_c", &caller),
            ],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();

        let root = jai_test_support::TestRoot::new("one-short-aggregate-abi");
        let object = root.join("module.o");
        std::fs::write(&object, &ir.object).unwrap();
        let program = format!(
            "#include <stdint.h>\n{declarations}\nint main(void) {{\n    return !(jai_member_plus_last({arguments}, one_short_value, {last}) == {expected})\n        | !(jai_call_c({arguments}, {last}) == {expected}) << 1;\n}}\n"
        );
        let source = root.join("checks.c");
        let executable = root.join(format!("checks{}", std::env::consts::EXE_SUFFIX));
        std::fs::write(&source, &program).unwrap();
        assert!(
            Command::new(jai_test_support::require_llvm_tool("clang"))
                .arg("-O0")
                .arg(&source)
                .arg(&object)
                .arg("-o")
                .arg(&executable)
                .status()
                .unwrap()
                .success(),
            "clang rejected:\n{program}"
        );
        let status = Command::new(&executable).status().unwrap();
        // Bit 0 is C calling the Jai definition, bit 1 the Jai caller of C.
        let disagreeing = match status.code() {
            Some(0) => return,
            Some(1) => "the Jai definition",
            Some(2) => "the Jai caller",
            Some(3) => "the Jai definition and the Jai caller",
            _ => "the checks program",
        };
        panic!("{disagreeing} disagreed with clang ({status})\n{program}\nIR:\n{ir}");
    }
}

#[test]
fn integer_union_one_register_short_passes_on_the_stack() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let mut case = OneShortCase::new();
    let u64_ty = case.primitive(PrimitiveType::U64);
    let pair = case.aggregate(AggregateKind::Struct, "UInt64Pair", &[
        ("first", u64_ty),
        ("second", u64_ty),
    ]);
    let union = case.aggregate(AggregateKind::Union, "UInt64PairUnion", &[
        ("pair", pair),
        ("scalar", u64_ty),
    ]);
    case.assert_matches_clang(&[u64_ty; 5], union, ("scalar", u64_ty, 0), OneShortC {
        declarations: r#"
struct UInt64Pair { uint64_t first; uint64_t second; };
union UInt64PairUnion { struct UInt64Pair pair; uint64_t scalar; };
const union UInt64PairUnion one_short_value = { .scalar = 41 };
uint64_t c_member_plus_last(uint64_t a, uint64_t b, uint64_t c, uint64_t d, uint64_t e,
                            union UInt64PairUnion value, uint64_t last) {
    return value.scalar + last;
}
extern uint64_t jai_member_plus_last(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t,
                                     union UInt64PairUnion, uint64_t);
extern uint64_t jai_call_c(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t);
"#,
        arguments: "1, 2, 3, 4, 5",
        last: "23",
        expected: "64",
    });
}

#[test]
fn sse_union_one_register_short_passes_on_the_stack() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let mut case = OneShortCase::new();
    let f64_ty = case.primitive(PrimitiveType::F64);
    let pair = case.aggregate(AggregateKind::Struct, "Float64Pair", &[
        ("first", f64_ty),
        ("second", f64_ty),
    ]);
    let union = case.aggregate(AggregateKind::Union, "Float64PairUnion", &[
        ("pair", pair),
        ("scalar", f64_ty),
    ]);
    case.assert_matches_clang(&[f64_ty; 7], union, ("scalar", f64_ty, 0), OneShortC {
        declarations: r#"
struct Float64Pair { double first; double second; };
union Float64PairUnion { struct Float64Pair pair; double scalar; };
const union Float64PairUnion one_short_value = { .pair = { 11.75, 99.5 } };
double c_member_plus_last(double a, double b, double c, double d, double e, double f, double g,
                          union Float64PairUnion value, double last) {
    return value.scalar + last;
}
extern double jai_member_plus_last(double, double, double, double, double, double, double,
                                   union Float64PairUnion, double);
extern double jai_call_c(double, double, double, double, double, double, double, double);
"#,
        arguments: "1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0",
        last: "19.25",
        expected: "31.0",
    });
}

#[test]
fn integer_struct_one_register_short_passes_on_the_stack() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let mut case = OneShortCase::new();
    let u64_ty = case.primitive(PrimitiveType::U64);
    let pair = case.aggregate(AggregateKind::Struct, "UInt64Pair", &[
        ("first", u64_ty),
        ("second", u64_ty),
    ]);
    case.assert_matches_clang(&[u64_ty; 5], pair, ("second", u64_ty, 8), OneShortC {
        declarations: r#"
struct UInt64Pair { uint64_t first; uint64_t second; };
const struct UInt64Pair one_short_value = { 11, 41 };
uint64_t c_member_plus_last(uint64_t a, uint64_t b, uint64_t c, uint64_t d, uint64_t e,
                            struct UInt64Pair value, uint64_t last) {
    return value.second + last;
}
extern uint64_t jai_member_plus_last(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t,
                                     struct UInt64Pair, uint64_t);
extern uint64_t jai_call_c(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t);
"#,
        arguments: "1, 2, 3, 4, 5",
        last: "23",
        expected: "64",
    });
}

#[test]
fn sse_struct_one_register_short_passes_on_the_stack() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let mut case = OneShortCase::new();
    let f64_ty = case.primitive(PrimitiveType::F64);
    let pair = case.aggregate(AggregateKind::Struct, "Float64Pair", &[
        ("first", f64_ty),
        ("second", f64_ty),
    ]);
    case.assert_matches_clang(&[f64_ty; 7], pair, ("second", f64_ty, 8), OneShortC {
        declarations: r#"
struct Float64Pair { double first; double second; };
const struct Float64Pair one_short_value = { 99.5, 11.75 };
double c_member_plus_last(double a, double b, double c, double d, double e, double f, double g,
                          struct Float64Pair value, double last) {
    return value.second + last;
}
extern double jai_member_plus_last(double, double, double, double, double, double, double,
                                   struct Float64Pair, double);
extern double jai_call_c(double, double, double, double, double, double, double, double);
"#,
        arguments: "1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0",
        last: "19.25",
        expected: "31.0",
    });
}

/// A mixed aggregate whose integer registers ran out while SSE registers
/// remain: its SSE eightbyte goes to the stack with the rest of it, and the
/// trailing double takes xmm0.
#[test]
fn mixed_struct_without_an_integer_register_passes_on_the_stack() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let mut case = OneShortCase::new();
    let u64_ty = case.primitive(PrimitiveType::U64);
    let f64_ty = case.primitive(PrimitiveType::F64);
    let mixed = case.aggregate(AggregateKind::Struct, "IntegerFloat", &[
        ("integer", u64_ty),
        ("floating", f64_ty),
    ]);
    case.assert_matches_clang(&[u64_ty; 6], mixed, ("floating", f64_ty, 8), OneShortC {
        declarations: r#"
struct IntegerFloat { uint64_t integer; double floating; };
const struct IntegerFloat one_short_value = { 7, 11.75 };
double c_member_plus_last(uint64_t a, uint64_t b, uint64_t c, uint64_t d, uint64_t e, uint64_t f,
                          struct IntegerFloat value, double last) {
    return value.floating + last;
}
extern double jai_member_plus_last(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t,
                                   struct IntegerFloat, double);
extern double jai_call_c(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, double);
"#,
        arguments: "1, 2, 3, 4, 5, 6",
        last: "19.25",
        expected: "31.0",
    });
}

#[test]
fn private_snapshots_keep_typed_lanes_in_ssa() {
    jai_base::run_on_compiler_stack(|| {
        // Only the roots have their addresses taken. Standalone emission would
        // choose the callable ABI for every procedure and miss the private path.
        let source = b"
            Vec :: struct { x, y: float32; }
            Packed :: struct #no_padding { code: u8; value: s64; }
            pass_packed :: (v: Packed) -> Packed #no_context { return v; }
            relay_packed :: (v: Packed) -> Packed #no_context { return pass_packed(v); }
            pass_text :: (v: string) -> string #no_context { return v; }
            relay_text :: (v: string) -> string #no_context { return pass_text(v); }
            pass_flag :: (v: [1]bool) -> [1]bool #no_context { return v; }
            relay_flag :: (v: [1]bool) -> [1]bool #no_context { return pass_flag(v); }
            pass_vec :: (v: Vec) -> Vec #no_context { return v; }
            relay_vec :: (v: Vec) -> Vec #no_context { return pass_vec(v); }
        ";
        use jai_semantic_model::Target;
        for target in [Target::LinuxX64, Target::Wasm64] {
            let program = SourceProgram::build(
                source,
                &["relay_text", "relay_flag", "relay_vec", "relay_packed"],
                target,
            );
            let image = program.image();
            let ir = LlvmModuleEmitter::new_with_aggregates(
                image.types(),
                image.constants(),
                image.aggregates(),
                &FrozenTarget::with_layout(*image.target()),
            )
            .emit_executable_graph(&program.0)
            .unwrap();
            let body = |name| body_ir(&ir, program.symbol(name));
            let text = body("pass_text");
            assert!(text.contains("insertvalue { i64, ptr }"), "{text}");
            // One addressable source home, no prologue or return scratch.
            assert_eq!(text.matches("alloca { i64, ptr }").count(), 1, "{text}");
            // The very same type must still have a private memory copy
            // when passed to the address-taken outer procedure.
            let public = program
                .0
                .abi_plan(program.key("relay_text"))
                .unwrap()
                .canonical();
            assert!(
                matches!(public.parameters()[0].transport(), jai_abi::ParameterTransport::Indirect(copy) if copy.purpose() == jai_abi::IndirectPurpose::Snapshot)
            );
            let relay = body("relay_text");
            assert!(relay.contains("extractvalue { i64, ptr }"), "{relay}");
            if target == Target::Wasm64 {
                assert!(
                    relay.contains(&format!("call void @{}(i64", program.symbol("pass_text"))),
                    "{relay}"
                );
            } else {
                assert!(text.contains("ret { i64, ptr }"), "{text}");
            }
            let flag = body("pass_flag");
            assert!(
                flag.contains("insertvalue [1 x i8]") && flag.contains("ret i8"),
                "{flag}"
            );
            assert!(
                !flag.contains("trunc i8") && !flag.contains("icmp ne i8"),
                "{flag}"
            );
            let caller = body("relay_flag");
            assert!(
                caller.contains("extractvalue [1 x i8]") && caller.contains("insertvalue [1 x i8]"),
                "{caller}"
            );
            let packed = body("pass_packed");
            assert!(packed.contains("insertvalue <{ i8, i64 }>"), "{packed}");
            if target == Target::LinuxX64 {
                assert!(packed.contains("ret { i8, i64 }"), "{packed}");
                assert!(body("relay_packed").contains("insertvalue <{ i8, i64 }>"));
            }
            let vector = body("pass_vec");
            assert!(vector.contains("insertelement <2 x float>"), "{vector}");
            assert!(
                body("relay_vec").contains("extractelement <2 x float>"),
                "{}",
                body("relay_vec")
            );
        }
    });
}

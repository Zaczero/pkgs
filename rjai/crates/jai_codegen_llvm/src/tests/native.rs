//! Native ABI, object, execution and debugger witnesses across targets.

use jai_jir::{SwitchCase, ValueClass};
use jai_semantic_model::{ExecutableCallingConvention, Target};
use object::{Object, ObjectSymbol};

use super::*;

#[test]
fn compare_u32_enum_flags_to_zero() {
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let mut aggregates = AggregateStore::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let backing = types.intern(Type::Primitive(PrimitiveType::U32));
    let flags = aggregates.declare(AggregateKey {
        kind: AggregateKind::EnumFlags,
        qualified_name: "LogFlags".into(),
        source_fingerprint: 9202,
    });
    aggregates.get_mut(flags).unwrap().underlying = Some(backing);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, flags);
    let flags_ty = types.intern(Type::Aggregate {
        definition: flags,
        arguments: Vec::new(),
    });
    let error = constants.intern(ConstantValue::Integer(1.into()));
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(0), ExecutableSignature {
        parameters: vec![flags_ty],
        returns: vec![bool_ty],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let flags = builder
        .add_block_parameter(entry, flags_ty, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(flags_ty, 4);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, flags, None).unwrap();
    let flags = builder.append_load(entry, place, None).unwrap();
    builder.append_store(entry, place, flags, None).unwrap();
    let error = builder
        .append_constant(entry, flags_ty, error, None)
        .unwrap();
    let bits = builder
        .append_binary(
            entry,
            flags_ty,
            flags,
            error,
            BinaryOp::And,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    // Checked `(flags & .ERROR) != 0` materializes the literal at the enum
    // type, not as a default-width integer with a width-changing Distinct cast.
    let zero = builder
        .append_constant(entry, flags_ty, zero, None)
        .unwrap();
    let result = builder
        .append_compare(entry, bool_ty, bits, zero, CompareOp::NotEqual, None)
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
    let bodies = [("is_error", &function)];
    let target = FrozenTarget::of(Target::LinuxX64);
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let context = jai_llvm::Context::new(jai_llvm::Llvm::load().unwrap()).unwrap();
    let (direct, _) = crate::build_standalone_module(&emitter, &context, &bodies).unwrap();
    {
        let module = direct;
        module.verify().unwrap();
        let ir = module.print_ir().unwrap();
        assert_eq!(ir.matches("alloca i32").count(), 1, "{ir}");
        assert_eq!(ir.matches("store i32").count(), 2, "{ir}");
        assert!(ir.contains("load i32,"), "{ir}");
        assert!(
            ir.lines()
                .any(|line| line.contains(" = and i32 ") && line.ends_with(", 1")),
            "{ir}"
        );
        assert!(
            ir.lines()
                .any(|line| line.contains(" = icmp ne i32 ") && line.ends_with(", 0")),
            "{ir}"
        );
    }
}

#[test]
fn emit_loop_switch_objects_for_all_targets() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let const_one = constants.intern(ConstantValue::Integer(1.into()));
        let const_zero = constants.intern(ConstantValue::Integer(0.into()));
        let const_four = constants.intern(ConstantValue::Integer(4.into()));
        let signature = ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![s32],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(7), signature);
        let entry = builder.create_block();
        let loop_block = builder.create_block();
        let done = builder.create_block();
        let counter = builder
            .add_block_parameter(loop_block, s32, ValueClass::Runtime)
            .unwrap();
        let result = builder
            .add_block_parameter(done, s32, ValueClass::Runtime)
            .unwrap();
        let zero = builder
            .append_constant(entry, s32, const_zero, None)
            .unwrap();
        let one = builder
            .append_constant(entry, s32, const_one, None)
            .unwrap();
        let four = builder
            .append_constant(entry, s32, const_four, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Branch {
                    target: loop_block,
                    arguments: vec![zero],
                },
                None,
            )
            .unwrap();
        let next = builder
            .append_binary(
                loop_block,
                s32,
                counter,
                one,
                BinaryOp::Add,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        builder
            .set_terminator(
                loop_block,
                Terminator::Switch {
                    value: next,
                    cases: vec![
                        SwitchCase {
                            value: 4,
                            target: done,
                            arguments: vec![four],
                        },
                        SwitchCase {
                            value: 5,
                            target: done,
                            arguments: vec![one],
                        },
                        SwitchCase {
                            value: 6,
                            target: loop_block,
                            arguments: vec![zero],
                        },
                    ],
                    default: loop_block,
                    default_arguments: vec![next],
                },
                None,
            )
            .unwrap();
        builder
            .set_terminator(
                done,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        let function = builder.finish().unwrap();
        let toolchain = required_toolchain();
        let root = jai_test_support::TestRoot::new("direct-parity");
        let llvm = jai_llvm::CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
        for platform in [
            Target::LinuxX64,
            Target::WindowsX64,
            Target::LinuxArm64,
            Target::Wasm64,
        ] {
            let target = FrozenTarget::of(platform);
            let emitter =
                LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                    .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::FATAL);
            let functions = [("probe", &function)];
            let context = llvm.context().unwrap();
            let (module, requirements) =
                crate::build_standalone_module(&emitter, &context, &functions).unwrap();
            module.verify().unwrap();
            let ir = module.print_ir().unwrap();
            assert!(
                ir.contains("phi i32 [ 0, %bb0 ]")
                    && ir.contains("switch i32")
                    && ir.contains("phi i32 [ 4, %guard.ok ], [ 1, %bb1_edge")
                    && ir.contains("[ 0, %bb1_edge"),
                "{ir}"
            );
            let options = LlvmCodegenOptions::default();
            let (direct, direct_requirements) = toolchain
                .compile_module(
                    &llvm,
                    module,
                    requirements,
                    &target,
                    &options,
                    LlvmOutputFormat::Object,
                    &[],
                )
                .unwrap();
            assert!(direct_requirements.is_empty());
            let object = object::File::parse(&*direct).unwrap();
            assert_eq!(object.format(), match platform {
                Target::WindowsX64 => object::BinaryFormat::Coff,
                Target::Wasm64 => object::BinaryFormat::Wasm,
                _ => object::BinaryFormat::Elf,
            });
            assert_eq!(object.architecture(), match platform {
                Target::LinuxArm64 => object::Architecture::Aarch64,
                Target::Wasm64 => object::Architecture::Wasm64,
                _ => object::Architecture::X86_64,
            });
            assert!(
                object
                    .symbols()
                    .any(|symbol| symbol.name() == Ok("probe") && symbol.is_definition())
            );
            if platform == Target::LinuxX64
                && cfg!(all(target_os = "linux", target_arch = "x86_64"))
            {
                let harness = root.join("probe.c");
                std::fs::write(
                    &harness,
                    "extern int probe(void); int main(void) { return probe() != 4; }\n",
                )
                .unwrap();
                {
                    let (name, bytes) = ("native", direct);
                    let object = root.join(format!("{name}.o"));
                    let output = root.join(name);
                    std::fs::write(&object, bytes).unwrap();
                    let linked =
                        std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
                            .arg(&harness)
                            .arg(&object)
                            .arg("-o")
                            .arg(&output)
                            .output()
                            .unwrap();
                    assert!(
                        linked.status.success(),
                        "{}",
                        String::from_utf8_lossy(&linked.stderr)
                    );
                    assert!(
                        std::process::Command::new(output)
                            .status()
                            .unwrap()
                            .success()
                    );
                }
            }
        }
    });
}

#[test]
fn preserve_data_image_relocations_and_snapshot_notes() {
    use jai_semantic_model::{
        DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation, DataImageRoot,
    };

    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let word = types.intern(Type::Primitive(PrimitiveType::U64));
        let pointer = types.intern(Type::Pointer {
            pointee: word,
            typed: true,
        });
        let aggregates = AggregateStore::new();
        let constants = ConstantInterner::new();
        let mut bytes = vec![0; 24];
        bytes[16..].copy_from_slice(&0x1234_5678_89AB_CDEF_u64.to_le_bytes());
        let image = DataImage {
            bytes,
            roots: vec![DataImageRoot {
                one_past: false,
                symbol: "head".into(),
                ty: pointer,
                offset: 0,
            }],
            allocations: vec![
                DataImageAllocation {
                    carrier: None,
                    symbol: "head".into(),
                    offset: 0,
                    size: 8,
                    align: 8,
                    origin: DataImageAllocationOrigin::ImageOwned,
                },
                DataImageAllocation {
                    carrier: None,
                    symbol: "backing".into(),
                    offset: 8,
                    size: 16,
                    align: 8,
                    origin: DataImageAllocationOrigin::DefaultIssued,
                },
            ],
            relocations: vec![DataImageRelocation {
                offset: 0,
                target: DataImageRelocationTarget::Allocation("backing".into()),
                addend: 8,
                callable: None,
                callable_signature: None,
            }],
        };
        let toolchain = required_toolchain();
        let llvm = jai_llvm::CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
        for platform in [Target::LinuxX64, Target::Wasm64] {
            let target = FrozenTarget::of(platform);
            let context = llvm.context().unwrap();
            let emitter =
                LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                    .with_data_image(&image);
            let (module, requirements) =
                crate::build_standalone_module(&emitter, &context, &[]).unwrap();
            module.verify().unwrap();
            let options = LlvmCodegenOptions::default();
            let (direct, direct_requirements) = toolchain
                .compile_module(
                    &llvm,
                    module,
                    requirements,
                    &target,
                    &options,
                    LlvmOutputFormat::Object,
                    &[],
                )
                .unwrap();
            assert_eq!(
                direct_requirements.len(),
                usize::from(platform == Target::LinuxX64)
            );
            {
                let object = &direct;
                jai_link::validate_snapshot_object(object, &direct_requirements).unwrap();
                assert!(
                    object
                        .windows(8)
                        .any(|bytes| bytes == 0x1234_5678_89AB_CDEF_u64.to_le_bytes())
                );
            }
        }
    });
}

#[test]
fn match_aggregate_abi_boundaries() {
    use super::aapcs64_abi::{aggregate_type, c_forwarder, identity_function};

    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let constants = ConstantInterner::new();
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let float_pair = aggregate_type(
            &mut types,
            &mut aggregates,
            "ParityPair",
            &[("a", f32_ty), ("b", f32_ty)],
            21501,
        );
        let identity = identity_function(21502, float_pair);
        let forward = c_forwarder(21503, 21504, "pair_identity", &[float_pair], &[float_pair]);
        let input = [("pair_identity", &identity), ("pair_forward", &forward)];
        let llvm = jai_llvm::CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
        let toolchain = required_toolchain();
        let root = jai_test_support::TestRoot::new("direct-abi");
        for (platform, expectation) in [
            (Target::LinuxX64, "<2 x float>"),
            (Target::WindowsX64, "i64"),
            (Target::LinuxArm64, "alignstack(8)"),
            (Target::Wasm64, "sret("),
        ] {
            let target = FrozenTarget::of(platform);
            let context = llvm.context().unwrap();
            let emitter =
                LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
            let (module, requirements) =
                crate::build_standalone_module(&emitter, &context, &input).unwrap();
            module.verify().unwrap();
            let native = module.print_ir().unwrap();
            {
                let ir = native.as_str();
                let definition = ir
                    .lines()
                    .find(|line| line.starts_with("define ") && line.contains("@pair_forward("))
                    .unwrap();
                assert!(
                    definition.contains(expectation),
                    "{platform:?}: {definition}"
                );
            }
            let options = LlvmCodegenOptions::default();
            let (direct, _) = toolchain
                .compile_module(
                    &llvm,
                    module,
                    requirements,
                    &target,
                    &options,
                    LlvmOutputFormat::Object,
                    &[],
                )
                .unwrap();
            if platform == Target::LinuxX64
                && cfg!(all(target_os = "linux", target_arch = "x86_64"))
            {
                let harness = root.join("pair.c");
                std::fs::write(&harness, "struct Pair { float a, b; }; extern struct Pair pair_forward(struct Pair); int main(void) { struct Pair v = pair_forward((struct Pair){1.25f, -7.5f}); return !(v.a == 1.25f && v.b == -7.5f); }\n").unwrap();
                {
                    let (name, bytes) = ("native", direct);
                    let object = root.join(format!("{name}.o"));
                    let output = root.join(name);
                    std::fs::write(&object, bytes).unwrap();
                    let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
                        .arg(&harness)
                        .arg(&object)
                        .arg("-o")
                        .arg(&output)
                        .output()
                        .unwrap();
                    assert!(
                        linked.status.success(),
                        "{}",
                        String::from_utf8_lossy(&linked.stderr)
                    );
                    assert!(
                        Command::new("timeout")
                            .arg("15s")
                            .arg(output)
                            .status()
                            .unwrap()
                            .success()
                    );
                }
            }
        }
    });
}

pub(super) fn standalone_object(
    emitter: &LlvmModuleEmitter<'_>,
    functions: &[(&str, &jai_jir::Function)],
    options: &LlvmCodegenOptions,
) -> (Vec<u8>, String) {
    let fixture = emitter.object_fixture(functions, options).unwrap();
    (fixture.object, fixture.ir)
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn asm_and_naked_bytes_use_native_abi() {
    use jai_asm_x64::{InlineAsmPlanBinding, InlineAsmRegisterClass, select_inline_asm_plan};
    use jai_jir::{
        InlineAsmBinding, InlineAsmBindingDestination, InlineAsmRegion, InlineAsmStatement,
        InlineAsmStatementKind,
    };

    let mut types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = FrozenTarget::of(Target::LinuxX64);
    let word = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut builder =
        FunctionBuilder::new(jai_jir::SignatureId(1), c_signature(vec![word], vec![word]));
    let entry = builder.create_block();
    let param = builder
        .add_block_parameter(entry, word, ValueClass::Runtime)
        .unwrap();
    let body = "add.q value, 1";
    let range = jai_base::TextRange::new(0, body.len());
    let register = InlineAsmRegisterClass::Gpr;
    let plan = select_inline_asm_plan("add.q", &["value", "1"], &[InlineAsmPlanBinding {
        slot: 0,
        name: "value".into(),
        class: register,
        fixed_register: None,
        value_extent: Some(8),
    }])
    .unwrap();
    let region = InlineAsmRegion {
        body_range: range,
        feature_range: None,
        body: body.into(),
        pins: Vec::new(),
        declared_features: Vec::new(),
        bindings: vec![InlineAsmBinding {
            name: "value".into(),
            class: register,
            fixed_register: None,
            value_extent: Some(8),
            storage_extent: None,
            source_value: Some(param),
            destination: InlineAsmBindingDestination::Result,
            range,
        }],
        statements: vec![InlineAsmStatement {
            kind: InlineAsmStatementKind::Instruction,
            range,
            mnemonic: None,
            width: None,
            operands: Vec::new(),
            plan: Some(plan),
        }],
    };
    let values = builder
        .append_inline_asm(entry, region, vec![param], vec![word], Vec::new(), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let bodies = [("increment", &function)];
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let options = LlvmCodegenOptions {
        optimization_level: crate::CodeGenLevel::Default,
        ..LlvmCodegenOptions::default()
    };
    let (direct, _) = standalone_object(&emitter, &bodies, &options);
    let root = jai_test_support::TestRoot::new("direct-asm-parity");
    let source = root.join("main.c");
    std::fs::write(
        &source,
        "extern long increment(long); int main(void) { return increment(42) != 43; }\n",
    )
    .unwrap();
    {
        let (name, bytes) = ("native", direct);
        let object = root.join(format!("{name}.o"));
        std::fs::write(&object, bytes).unwrap();
        let executable = root.join(name);
        let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
            .args([&source, &object])
            .arg("-o")
            .arg(&executable)
            .output()
            .unwrap();
        assert!(
            linked.status.success(),
            "{}",
            String::from_utf8_lossy(&linked.stderr)
        );
        assert!(
            Command::new(executable).status().unwrap().success(),
            "{name}"
        );
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn c_signature(parameters: Vec<TypeId>, returns: Vec<TypeId>) -> ExecutableSignature {
    ExecutableSignature {
        parameters,
        returns,
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm_memory_intrinsics_execute() {
    let target = FrozenTarget::of(Target::Wasm64);
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let i32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let build = |grow| {
        let mut builder =
            FunctionBuilder::new(jai_jir::SignatureId(1), c_signature(vec![], vec![u64_ty]));
        let signature = jai_jir::SignatureId(2);
        let (symbol, types) = if grow {
            ("llvm.wasm.memory.grow.i64", vec![i32_ty, u64_ty])
        } else {
            ("llvm.wasm.memory.size.i64", vec![i32_ty])
        };
        builder.register_signature(signature, c_signature(types, vec![u64_ty]));
        let entry = builder.create_block();
        let mut arguments = vec![builder.append_constant(entry, i32_ty, zero, None).unwrap()];
        if grow {
            arguments.push(builder.append_constant(entry, u64_ty, one, None).unwrap());
        }
        let values = builder
            .append_call(
                entry,
                Callee::Direct {
                    symbol: symbol.into(),
                    signature,
                },
                arguments,
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values }, None)
            .unwrap();
        builder.finish().unwrap()
    };
    let (size, grow) = (build(false), build(true));
    let bodies = [("probe_size", &size), ("probe_grow", &grow)];
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let options = LlvmCodegenOptions::default();
    let (direct, ir) = standalone_object(&emitter, &bodies, &options);
    assert!(ir.contains("@llvm.wasm.memory.size.i64(i32 0)"), "{ir}");
    assert!(
        ir.contains("@llvm.wasm.memory.grow.i64(i32 0, i64 1)"),
        "{ir}"
    );
    let root = jai_test_support::TestRoot::new("direct-memory64-parity");
    let (name, bytes) = ("memory", direct);
    let object = root.join(format!("{name}.o"));
    std::fs::write(&object, bytes).unwrap();
    let wasm = super::wasm_abi::wasm64_shared_module(
        &root,
        target.clone(),
        &[&object],
        &["probe_size", "probe_grow"],
        name,
    );
    super::wasm_abi::observe_memory64_growth(&wasm, name);
}

#[test]
fn split_program_resolve_data_and_body_aliases() {
    use std::collections::BTreeSet;

    use jai_jir::JirRootKind;

    use crate::cgu::Partition;
    use crate::ir_module::ModuleFunctions;

    jai_base::run_on_compiler_stack(|| {
        let source = super::debug_info::retained_debug_source(
            FileId(249),
            "cgu.jai",
            b"p :: () -> s32 { return 17; }\n",
            jai_base::TextRange::new(0, 1),
        );
        let stores = jai_semantic_model::SemanticStoreOwner::new();
        let section_names = [".direct.zero", ".direct.zero\"quoted"];
        let program = super::ir_module::certified::value_fixture(
            &stores,
            |entry| JirRootKind::Program { entry },
            Some(&source),
            &section_names,
        );
        let image = program.image();
        let target = FrozenTarget::with_layout(*image.target());
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        let options = LlvmCodegenOptions::default();
        let toolchain = required_toolchain();
        let cgu = CguOptions {
            jobs: 4,
            min_functions: 0,
            ..CguOptions::default()
        };
        let (emitter, all) = emitter.prepare_program(&program).unwrap();
        let visible = BTreeSet::from(["first", "second", "export_first", "export_second", "entry"]);
        let plan = CguPlan::new(
            all.iter()
                .map(|(name, body)| (*name, body.function().instructions.len())),
            emitter
                .program_exports
                .iter()
                .map(|(body, alias)| (body.as_str(), alias.as_str())),
            cgu,
        )
        .unwrap();
        let environment = TypedConstantEnvironment::from_frozen(image);
        let llvm = jai_llvm::CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
        let mut direct = Vec::new();
        for (index, unit) in plan.units().iter().enumerate() {
            let bodies = all
                .iter()
                .filter(|(name, _)| unit.contains(name))
                .copied()
                .collect::<Vec<_>>();
            let input = || ModuleFunctions::Certified {
                program: &program,
                functions: &bodies,
                debug: None,
            };
            let partition = Some(Partition {
                index,
                plan: &plan,
                all: &all,
                visible: &visible,
                naked: &Default::default(),
                debug_globals: &Default::default(),
            });
            let context = llvm.context().unwrap();
            let (module, requirements) = crate::build_module(
                &emitter,
                &context,
                input(),
                Some(&environment),
                partition,
                LlvmOutputFormat::Object,
            )
            .unwrap();
            module.verify().unwrap();
            let (object, _) = toolchain
                .compile_module(
                    &llvm,
                    module,
                    requirements,
                    &target,
                    &options,
                    LlvmOutputFormat::Object,
                    &[],
                )
                .unwrap();
            direct.push(object);
        }
        {
            let objects = direct;
            assert_eq!(objects.len(), 4);
            let root = jai_test_support::TestRoot::new("direct-cgu-parity");
            let mut paths = Vec::new();
            let mut definitions = BTreeMap::new();
            let mut data_ref_units = Vec::new();
            for (index, bytes) in objects.iter().enumerate() {
                let file = object::File::parse(bytes.as_slice()).unwrap();
                for name in section_names {
                    let section = file.section_by_name(name);
                    if index == 0 {
                        let section =
                            section.unwrap_or_else(|| panic!("missing zero-fill section {name:?}"));
                        assert_eq!(section.kind(), object::SectionKind::UninitializedData);
                        assert_eq!(section.size(), 33);
                        assert_eq!(section.align(), 16);
                        assert!(section.file_range().is_none());
                    } else {
                        assert!(section.is_none(), "unit {index} owns {name:?}");
                    }
                }
                for symbol in file.symbols() {
                    let Ok(name) = symbol.name() else { continue };
                    if symbol.is_definition() && !symbol.is_local() {
                        assert!(
                            definitions.insert(name.to_owned(), index).is_none(),
                            "duplicate {name}"
                        );
                    } else if name == "cgu_shared_counter" && symbol.is_undefined() {
                        data_ref_units.push(index);
                    }
                }
                let path = root.join(format!("unit{index}.o"));
                std::fs::write(&path, bytes).unwrap();
                paths.push(path);
            }
            assert_eq!(definitions["cgu_shared_counter"], 0);
            assert!(!data_ref_units.is_empty() && data_ref_units.iter().all(|index| *index != 0));
            assert_eq!(definitions["first"], definitions["export_first"]);
            assert_eq!(definitions["second"], definitions["export_second"]);
            #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
            {
                let source = root.join("harness.c");
                std::fs::write(
                    &source,
                    r#"
extern void export_first(int *), export_second(int *);
int external_value(void) { return 41; }
int external_fixed(int tag, ...) { return tag; }
int external_tail(int tag, ...) { return tag; }
int main(void) {
    int a = 0, b = 0;
    export_first(&a); export_second(&b);
    return a != 17 || b != 29;
}
"#,
                )
                .unwrap();
                let executable = root.join("harness");
                let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
                    .arg(source)
                    .args(paths)
                    .args(["-no-pie", "-o"])
                    .arg(&executable)
                    .output()
                    .unwrap();
                assert!(
                    linked.status.success(),
                    "{}",
                    String::from_utf8_lossy(&linked.stderr)
                );
                assert!(Command::new(executable).status().unwrap().success());
            }
        }
    });
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn numeric_casts_and_traps_execute() {
    use std::os::unix::process::ExitStatusExt;
    let mut types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let s8 = types.intern(Type::Primitive(PrimitiveType::S8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let array = types.intern(Type::FixedArray {
        element: s32,
        length: 1,
    });
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut deps = Vec::new();
    for (number, name, args, result) in [
        (1, "residue", vec![f64_ty], s32),
        (2, "checked_narrow", vec![s32], s8),
        (3, "checked_add", vec![s32, s32], s32),
        (4, "divide", vec![s32, s32], s32),
        (5, "check_index", vec![u32_ty, s32], s32),
        (6, "from_double", vec![f64_ty], s32),
        (7, "from_float", vec![f32_ty], s32),
        (8, "to_unsigned", vec![f64_ty], u32_ty),
    ] {
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(number), ExecutableSignature {
            parameters: args.clone(),
            returns: vec![result],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = builder.create_block();
        let args = args
            .into_iter()
            .map(|ty| {
                builder
                    .add_block_parameter(block, ty, ValueClass::Runtime)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let return_value = match name {
            "residue" => builder
                .append_cast(block, result, args[0], CastKind::UncheckedFloatToInt, None)
                .unwrap(),
            "checked_narrow" | "from_double" | "from_float" | "to_unsigned" => builder
                .append_cast(block, result, args[0], CastKind::Explicit, None)
                .unwrap(),
            "check_index" => {
                let place = builder.add_stack_place(array, 4);
                builder.append_alloc_stack(block, place, None).unwrap();
                let selected = builder
                    .append_project_index_at(block, place, args[0], s32, 4, true, None)
                    .unwrap();
                builder
                    .append_store(block, selected, args[1], None)
                    .unwrap();
                builder.append_load(block, selected, None).unwrap()
            },
            _ => builder
                .append_binary(
                    block,
                    result,
                    args[0],
                    args[1],
                    if name == "divide" {
                        BinaryOp::Div
                    } else {
                        BinaryOp::Add
                    },
                    OverflowMode::Checked,
                    None,
                )
                .unwrap(),
        };
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![return_value],
                },
                None,
            )
            .unwrap();
        deps.push((name, builder.finish().unwrap()));
    }
    let bodies = deps
        .iter()
        .map(|(label, f)| (*label, f))
        .collect::<Vec<_>>();
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_cast_bounds_check(jai_base::RuntimeCheckMode::FATAL)
        .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::FATAL)
        .with_array_bounds_check(true);
    let returning =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_cast_bounds_check(jai_base::RuntimeCheckMode::NONFATAL)
            .with_check_hooks([jai_runtime_abi::CAST_BOUNDS_CHECK_FAIL_SYMBOL.to_owned()]);
    let off = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_cast_bounds_check(jai_base::RuntimeCheckMode::OFF);
    let root = jai_test_support::TestRoot::new("direct-scalar-parity");
    let harness = root.join("driver.c");
    std::fs::write(&harness, r#"
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/prctl.h>
extern int32_t residue(double), checked_add(int32_t, int32_t), divide(int32_t, int32_t), check_index(uint32_t, int32_t);
extern signed char checked_narrow(int32_t);
extern int32_t from_double(double), from_float(float);
extern uint32_t to_unsigned(double);
static unsigned reports;
static uint64_t residue_bits;
void __cast_bounds_check_fail(uint64_t before, uint32_t bf, uint64_t after, uint32_t af,
                              uint8_t fatal, int64_t line, const char *file) {
    reports++;
    residue_bits = after;
    fprintf(stderr, "fatal=%d pre=%u post=%u\n", fatal, bf, af);
}
int main(int argc, char **argv) {
    // Exercise native fault delivery without enqueueing a host core per trap.
    if (argc > 1) prctl(PR_SET_DUMPABLE, 0L);
    switch (argc == 1 ? 'o' : argv[1][0]) {
      case 'f': return from_double(NAN);
      case 'l': return from_double(-2147483649.0);
      case 'u': return to_unsigned(4294967296.0);
      case 'v': return divide(INT32_MIN, -1);
      case 'n': return residue(INFINITY);
      case 'c': return checked_narrow(128);
      case 'a': return checked_add(INT32_MAX, 1);
      case 'i': return check_index(1, 23);
      case 'd': return divide(7, 0);
      default:
        if (from_double(-2147483648.75) != INT32_MIN || from_double(2147483647.75) != INT32_MAX ||
            from_float(-2147483648.0f) != INT32_MIN || to_unsigned(-0.75) != 0 ||
            to_unsigned(4294967295.75) != UINT32_MAX || reports != 0) return 1;
#ifdef RETURNING
        if (from_double(-4294967299.75) != -3 || reports != 1 || residue_bits != (uint64_t)-3 ||
            to_unsigned(4294967297.0) != 1 || reports != 2 || residue_bits != 1 ||
            from_double(0x1p200) != 0 || reports != 3 || residue_bits != 0) return 2;
#endif
#ifdef OFF
        return residue(-2147483648.75) != INT32_MIN || residue(2147483647.75) != INT32_MAX;
#else
        return residue(4294967299.75) != 3 || residue(-4294967299.75) != -3 ||
          residue(0x1p200) != 0 || residue(-0x1p-1022) != 0 || checked_narrow(-128) != -128 ||
          checked_add(31, 12) != 43 || divide(-21, 3) != -7 || check_index(0, 23) != 23;
#endif
    }
}
"#).unwrap();
    for optimization_level in [0u8, 2] {
        let options = LlvmCodegenOptions {
            optimization_level: optimization_level.try_into().unwrap(),
            ..LlvmCodegenOptions::default()
        };
        for (name, emitter) in [
            ("native", &emitter),
            ("off", &off),
            ("returning", &returning),
        ] {
            let (bytes, ir) = standalone_object(emitter, &bodies, &options);
            assert!(ir.contains("fptosi") && ir.contains("fptoui"), "{ir}");
            let file = root.join(format!("{name}-o{optimization_level}.o"));
            std::fs::write(&file, bytes).unwrap();
            let executable = root.join(format!("{name}-o{optimization_level}"));
            let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
                .args((name == "off").then_some("-DOFF"))
                .args((name == "returning").then_some("-DRETURNING"))
                .args([&harness, &file])
                .arg("-o")
                .arg(&executable)
                .output()
                .unwrap();
            assert!(
                linked.status.success(),
                "{}",
                String::from_utf8_lossy(&linked.stderr)
            );
            assert!(
                Command::new(&executable).output().unwrap().status.success(),
                "{name} O{optimization_level}"
            );
            if name == "off" {
                continue;
            }
            let faults: &[(&str, i32)] = if name == "returning" {
                &[("f", 4), ("n", 4)]
            } else {
                &[
                    ("n", 4),
                    ("c", 4),
                    ("a", 4),
                    ("i", 4),
                    ("d", 8),
                    ("f", 4),
                    ("l", 4),
                    ("u", 4),
                    ("v", 4),
                ]
            };
            for &(fault, signal) in faults {
                let output = Command::new(&executable).arg(fault).output().unwrap();
                if name == "returning" {
                    // Checked NaN and range-suppressed infinity both report
                    // exactly once without an integer payload, then trap.
                    assert_eq!(
                        output.stderr, b"fatal=1 pre=0 post=0\n",
                        "O{optimization_level}: {fault}"
                    );
                }
                assert_eq!(
                    output.status.signal(),
                    Some(signal),
                    "{name} O{optimization_level}: {fault}"
                );
            }
        }
    }
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm_i128_keeps_high_multiply_word() {
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let sixty_four = constants.intern(ConstantValue::Integer(64.into()));
    let target = FrozenTarget::of(Target::Wasm64);
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1), ExecutableSignature {
        parameters: vec![u64_ty; 2],
        returns: vec![u64_ty],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let lhs = builder
        .add_block_parameter(entry, u64_ty, ValueClass::Runtime)
        .unwrap();
    let rhs = builder
        .add_block_parameter(entry, u64_ty, ValueClass::Runtime)
        .unwrap();
    let lhs = builder
        .append_cast(entry, u128_ty, lhs, CastKind::Numeric, None)
        .unwrap();
    let rhs = builder
        .append_cast(entry, u128_ty, rhs, CastKind::Numeric, None)
        .unwrap();
    let mul = builder
        .append_binary(
            entry,
            u128_ty,
            lhs,
            rhs,
            BinaryOp::Mul,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let shift = builder
        .append_constant(entry, u64_ty, sixty_four, None)
        .unwrap();
    let high = builder
        .append_binary(
            entry,
            u128_ty,
            mul,
            shift,
            BinaryOp::Shr,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let high = builder
        .append_cast(entry, u64_ty, high, CastKind::Truncate, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![high] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let bodies = [("mul_high", &function)];
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let root = jai_test_support::TestRoot::new("direct-wasm-i128");
    let options = LlvmCodegenOptions::default();
    let (direct, ir) = standalone_object(&emitter, &bodies, &options);
    for name in ["__multi3", "__ashlti3", "__ashrti3", "__lshrti3"] {
        assert!(
            ir.contains(&format!("define weak hidden void @{name}(")),
            "{ir}"
        );
    }
    {
        let (name, bytes) = ("native", direct);
        let object = root.join(format!("{name}.o"));
        std::fs::write(&object, bytes).unwrap();
        let wasm = super::wasm_abi::wasm64_shared_module(
            &root,
            target.clone(),
            &[&object],
            &["mul_high"],
            name,
        );
        super::wasm_abi::run_node_wasm64(
            &wasm,
            r#"
const fs = require('node:fs');
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
const instance = new WebAssembly.Instance(module, {});
const a = 0xfffefe010aabbccdn, b = 0xaacccddee1234567n;
const actual = BigInt.asUintN(64, instance.exports.mul_high(a, b));
const expected = (a * b) >> 64n;
if (actual !== expected) throw new Error(`${actual} != ${expected}`);
"#,
            name,
        )
        .unwrap();
    }
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn any_union_and_large_array_compare_their_values() {
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let mut aggregates = AggregateStore::new();
    let tag_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let string = types.intern(Type::Primitive(PrimitiveType::String));
    let any = types.intern(Type::Primitive(PrimitiveType::Any));
    let array = types.intern(Type::FixedArray {
        element: f64_ty,
        length: 32,
    });
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "EqualityUnion".into(),
        source_fingerprint: 9201,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    let tag = constants.intern(ConstantValue::Integer(2.into()));
    let nine = constants.intern(ConstantValue::Integer(9.into()));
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
            union_tag: Some(tag).into(),
            ..jai_semantic_model::test_fixtures::default_field(s32)
        },
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, union);
    let union_value = constants.intern(ConstantValue::Aggregate {
        ty: union_ty,
        fields: vec![(None, nine)],
    });
    let mut functions = Vec::new();
    for (number, name, ty, alignment) in [
        (1, "same_any", any, 8),
        (2, "same_union", union_ty, 4),
        (3, "same_array", array, 8),
        (4, "is_union_nine", union_ty, 4),
        (5, "same_string", string, 8),
    ] {
        let pointer = types.intern(Type::Pointer {
            pointee: ty,
            typed: true,
        });
        let count = if name == "is_union_nine" { 1 } else { 2 };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(number), ExecutableSignature {
            parameters: vec![pointer; count],
            returns: vec![bool_ty],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let entry = builder.create_block();
        let args = (0..count)
            .map(|_| {
                builder
                    .add_block_parameter(entry, pointer, ValueClass::Runtime)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let mut values = Vec::new();
        for arg in args {
            let place = builder
                .append_project_dereference(entry, arg, ty, alignment, None)
                .unwrap();
            values.push(builder.append_load(entry, place, None).unwrap());
        }
        if count == 1 {
            values.push(
                builder
                    .append_constant(entry, ty, union_value, None)
                    .unwrap(),
            );
        }
        let equal = builder
            .append_compare(entry, bool_ty, values[0], values[1], CompareOp::Equal, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![equal],
                },
                None,
            )
            .unwrap();
        functions.push((name, builder.finish().unwrap()));
    }
    let bodies = functions
        .iter()
        .map(|(name, f)| (*name, f))
        .collect::<Vec<_>>();
    let target = FrozenTarget::of(Target::LinuxX64);
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_bulk_memory(true);
    let options = LlvmCodegenOptions {
        optimization_level: crate::CodeGenLevel::Default,
        ..LlvmCodegenOptions::default()
    };
    let (direct, _) = standalone_object(&emitter, &bodies, &options);
    let root = jai_test_support::TestRoot::new("direct-equality");
    let harness = root.join("harness.c");
    std::fs::write(&harness, r#"
#include <math.h>
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
struct String { uint64_t count; const char *data; };
extern bool same_string(const struct String *, const struct String *);
#ifdef CHECK_BYTE_CALLS
static unsigned byte_calls;
extern int __real_memcmp(const void *, const void *, size_t);
int __wrap_memcmp(const void *a, const void *b, size_t n) {
    ++byte_calls;
    return __real_memcmp(a, b, n);
}
#endif
struct Info { uint64_t kind, size; };
struct Any { struct Info *type; int *payload; };
struct Tagged { uint8_t tag, padding[3]; int payload; };
extern bool same_any(const struct Any *, const struct Any *);
extern bool same_union(const struct Tagged *, const struct Tagged *), is_union_nine(const struct Tagged *);
extern bool same_array(const double *, const double *);
int main(void) {
    struct String short_s = {1, "a"}, long_s = {2, "ab"}, other = {1, "b"}, zero = {0, ""};
    if (same_string(&short_s, &long_s) || !same_string(&zero, &zero)) return 5;
#ifdef CHECK_BYTE_CALLS
    if (byte_calls != 0) return 6;
#endif
    if (!same_string(&short_s, &short_s) || same_string(&short_s, &other)) return 7;
    int a = 19, b = 19, c = 23;
    struct Info x = {0, 4}, y = {0, 4};
    struct Any v = {&x, &a}, w = {&x, &b}, n = {&x, &c}, different = {&y, &a}, empty = {0, 0};
    if (!same_any(&v, &w) || same_any(&v, &n) || same_any(&v, &different) || !same_any(&empty, &empty)) return 1;
    struct Tagged left = {2, {0,0,0}, 9}, right = {2, {1,2,3}, 9}, mismatch = {3, {0,0,0}, 9};
    if (!same_union(&left, &right) || same_union(&left, &mismatch) || !is_union_nine(&right)) return 2;
    double f[32] = {0}, g[32] = {0};
    f[31] = -0.0;
    if (!same_array(f,g)) return 3;
    f[31] = g[31] = NAN;
    return same_array(f,g) ? 4 : 0;
}
"#).unwrap();
    {
        let (name, bytes) = ("native", direct);
        let object = root.join(format!("{name}.o"));
        std::fs::write(&object, bytes).unwrap();
        let executable = root.join(name);
        let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
            .arg("-DCHECK_BYTE_CALLS")
            .arg("-Wl,--wrap=memcmp")
            .args([&harness, &object])
            .arg("-o")
            .arg(&executable)
            .output()
            .unwrap();
        assert!(
            linked.status.success(),
            "{}",
            String::from_utf8_lossy(&linked.stderr)
        );
        let result = Command::new(executable).status().unwrap();
        assert!(result.success(), "{name}: {result:?}");
    }
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn split_aggregate_constant_retains_callable_binding() {
    use std::collections::BTreeSet;

    use jai_jir::{ExecutableStage, JirRootKind, NativeEmissionInputs};
    use jai_semantic_model::{CallingConvention, MetadataOwnerId, SemanticStoreOwner};

    use crate::cgu::Partition;
    use crate::ir_module::ModuleFunctions;

    jai_base::run_on_compiler_stack(|| {
        let stores = SemanticStoreOwner::new();
        let universe = stores.universe_id();
        let entry_key = super::ir_module::test_body_key(universe, 1, ExecutableStage::Runtime);
        let leaf_key = super::ir_module::test_body_key(universe, 2, ExecutableStage::Runtime);
        let (s32, pair, pair_ptr, aggregate, answer) = {
            let mut store = stores.construction();
            let s32 = store.intern_type(Type::Primitive(PrimitiveType::S32));
            let callback = store.intern_type(Type::Procedure {
                parameters: vec![],
                returns: vec![s32],
                return_names: vec![None],
                directives: Default::default(),
                must_returns: vec![false],
                generic_parameters: vec![],
                calling_convention: CallingConvention::Jai,
                context: false,
                variadic_parameter: None,
                specialization_key: vec![],
            });
            let pair = store.intern_type(Type::FixedArray {
                element: callback,
                length: 1,
            });
            let pair_ptr = store.intern_type(Type::Pointer {
                pointee: pair,
                typed: true,
            });
            let callable = store.intern_constant(ConstantValue::Procedure {
                symbol: "discovery_only".into(),
                ty: callback,
                callable: leaf_key.callable_identity().unwrap(),
            });
            let aggregate = store.intern_constant(ConstantValue::Aggregate {
                ty: pair,
                fields: vec![(None, callable)],
            });
            let answer = store.intern_constant(ConstantValue::Integer(73.into()));
            (s32, pair, pair_ptr, aggregate, answer)
        };
        let mut entry =
            FunctionBuilder::new(jai_jir::SignatureId(1), c_signature(vec![pair_ptr], vec![]));
        entry.set_runtime(true);
        let block = entry.create_block();
        let out = entry
            .add_block_parameter(block, pair_ptr, ValueClass::Runtime)
            .unwrap();
        let out = entry
            .append_project_dereference(block, out, pair, 8, None)
            .unwrap();
        let value = entry.append_constant(block, pair, aggregate, None).unwrap();
        entry.append_store(block, out, value, None).unwrap();
        entry
            .set_terminator(block, Terminator::Return { values: vec![] }, None)
            .unwrap();
        let entry = entry.finish().unwrap();
        let mut leaf = FunctionBuilder::new(jai_jir::SignatureId(2), ExecutableSignature {
            calling_convention: ExecutableCallingConvention::Jai,
            ..c_signature(vec![], vec![s32])
        });
        leaf.set_runtime(true);
        let block = leaf.create_block();
        let value = leaf.append_constant(block, s32, answer, None).unwrap();
        leaf.set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
        let leaf = leaf.finish().unwrap();
        let target = FrozenTarget::of(Target::LinuxX64);
        let execution_owner = MetadataOwnerId(1);
        let image = jai_jir::FrozenSemanticImage::from_functions(
            stores.snapshot(),
            *target.semantic(),
            execution_owner,
            std::iter::empty(),
            std::iter::empty(),
            [&entry, &leaf],
        )
        .unwrap();
        let graph = jai_jir::ExecutableGraph::new(
            [(entry_key.clone(), entry), (leaf_key.clone(), leaf)].into(),
            BTreeMap::new(),
            BTreeMap::new(),
            [entry_key.clone()].into(),
        )
        .unwrap();
        let native = NativeEmissionInputs::new(
            None,
            BTreeMap::new(),
            [
                (entry_key.clone(), "store_callback".into()),
                (leaf_key.clone(), "certified_leaf".into()),
            ]
            .into(),
            vec![entry_key.clone(), leaf_key.clone()],
            vec![],
            BTreeMap::new(),
            jai_semantic_model::OutputProjectionBuilder::new(&target).finish(),
        );
        let program = jai_jir::CertifiedJirProgram::seal(
            graph,
            image,
            JirRootKind::Program {
                entry: entry_key.clone(),
            },
            jai_jir::JirCertificationIdentity {
                universe,
                target: *target.semantic(),
                execution_owner,
            },
            JirCapabilitySet::llvm(),
            Some(native),
        )
        .unwrap();
        let image = program.image();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        let (emitter, all) = emitter.prepare_program(&program).unwrap();
        let visible = BTreeSet::from(["store_callback"]);
        let cgu = CguOptions {
            jobs: 3,
            min_functions: 0,
            ..CguOptions::default()
        };
        let plan = CguPlan::new(
            all.iter()
                .map(|(name, body)| (*name, body.function().instructions.len())),
            [],
            cgu,
        )
        .unwrap();
        assert_eq!(plan.owner("store_callback"), Some(1));
        assert_eq!(plan.owner("certified_leaf"), Some(2));
        let options = LlvmCodegenOptions::default();
        let environment = TypedConstantEnvironment::from_frozen(image);
        let llvm = jai_llvm::CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
        let toolchain = required_toolchain();
        let root = jai_test_support::TestRoot::new("direct-constant-callable");
        let harness = root.join("callable.c");
        std::fs::write(&harness, "typedef void (*callback)(int *); extern void store_callback(callback *); int main(void) { callback f = 0; int answer = 0; store_callback(&f); if (!f) return 1; f(&answer); return answer != 73; }\n").unwrap();
        let mut paths = Vec::new();
        for (index, unit) in plan.units().iter().enumerate() {
            let bodies = all
                .iter()
                .filter(|(name, _)| unit.contains(name))
                .copied()
                .collect::<Vec<_>>();
            let input = || ModuleFunctions::Certified {
                program: &program,
                functions: &bodies,
                debug: None,
            };
            let partition = Some(Partition {
                index,
                plan: &plan,
                all: &all,
                visible: &visible,
                naked: &Default::default(),
                debug_globals: &Default::default(),
            });
            let context = llvm.context().unwrap();
            let (module, requirements) = crate::build_module(
                &emitter,
                &context,
                input(),
                Some(&environment),
                partition,
                LlvmOutputFormat::Object,
            )
            .unwrap();
            module.verify().unwrap();
            if index == 1 {
                {
                    let ir = module.print_ir().unwrap();
                    assert!(
                        ir.contains("declare hidden void @certified_leaf(ptr"),
                        "{ir}"
                    );
                    assert!(!ir.contains("discovery_only"), "{ir}");
                }
            }
            let direct = toolchain
                .compile_module(
                    &llvm,
                    module,
                    requirements,
                    &target,
                    &options,
                    LlvmOutputFormat::Object,
                    &[],
                )
                .unwrap()
                .0;
            {
                let bytes = direct;
                let path = root.join(format!("unit-{index}.o"));
                std::fs::write(&path, bytes).unwrap();
                paths.push(path);
            }
        }
        {
            let binary = root.join("callback");
            let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
                .arg(&harness)
                .args(paths)
                .args(["-no-pie", "-o"])
                .arg(&binary)
                .output()
                .unwrap();
            assert!(
                linked.status.success(),
                "{}",
                String::from_utf8_lossy(&linked.stderr)
            );
            assert!(Command::new(binary).status().unwrap().success());
        }
    });
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn debug_resolves_types_and_expansion_records() {
    use jai_jir::{
        DebugExpansionKind, DebugInlineLocation, DebugScope, DebugScopeId, DebugScopeKind,
        DebugSourceOwner, DebugSourcePosition, DebugVariable, DebugVariableBinding,
        DebugVariableKind,
    };

    jai_base::run_on_compiler_stack(|| {
        let origin = super::debug_info::retained_debug_source(
            FileId(601),
            "caller.jai",
            b"probe :: () {}\n",
            jai_base::TextRange::new(0, 5),
        );
        let expansion = super::debug_info::retained_debug_source(
            FileId(602),
            "generated.jai",
            b"external;\n",
            jai_base::TextRange::new(0, 8),
        );
        let caller = DebugSourcePosition::source(origin.clone());
        let generated = DebugSourcePosition::source(expansion.clone());
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let constants = ConstantInterner::new();
        let shape = |store: &mut AggregateStore, name: &str| {
            store.declare(AggregateKey {
                kind: AggregateKind::Struct,
                qualified_name: name.to_owned(),
                source_fingerprint: 601,
            })
        };
        let a = shape(&mut aggregates, "DebugA");
        let b = shape(&mut aggregates, "DebugB");
        let a_ty = types.intern(Type::Aggregate {
            definition: a,
            arguments: vec![],
        });
        let b_ty = types.intern(Type::Aggregate {
            definition: b,
            arguments: vec![],
        });
        let a_ptr = types.intern(Type::Pointer {
            pointee: a_ty,
            typed: true,
        });
        let b_ptr = types.intern(Type::Pointer {
            pointee: b_ty,
            typed: true,
        });
        for (def, ty) in [(a, b_ptr), (b, a_ptr)] {
            aggregates.get_mut(def).unwrap().publish_test_fields(vec![(
                "next".into(),
                jai_semantic_model::test_fixtures::default_field(ty),
                vec![],
            )]);
            jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, def);
        }
        let mut builder = FunctionBuilder::new(
            jai_jir::SignatureId(34),
            c_signature(vec![a_ptr], vec![a_ptr]),
        );
        let entry = builder.create_block();
        builder.set_debug(true);
        builder.set_debug_definition(caller.clone());
        builder.set_debug_name("probe");
        let formal = builder
            .add_block_parameter(entry, a_ptr, ValueClass::Runtime)
            .unwrap();
        let home = builder.add_stack_place(a_ptr, 8);
        builder.append_alloc_stack(entry, home, None).unwrap();
        builder.append_store(entry, home, formal, None).unwrap();
        builder.add_debug_variable(DebugVariable {
            name: "param".into(),
            ty: a_ptr,
            declared_at: caller.clone(),
            scope: None,
            owner: DebugSourceOwner::Authored,
            binding: DebugVariableBinding::Storage {
                place: home,
                kind: DebugVariableKind::Parameter {
                    incoming_value: formal,
                    argument_index: 1,
                },
                available_after: builder.last_instruction(),
            },
        });
        let external = builder.add_external_place(a_ptr, 8, "external_cell", None);
        for name in ["external_name", "alias_in_debugger"] {
            builder.add_debug_global(jai_jir::DebugGlobal {
                name: name.into(),
                ty: a_ptr,
                declared_at: caller.clone(),
                symbol: "external_cell".into(),
                is_definition: false,
            });
        }
        let scope = DebugScopeId(0);
        builder
            .install_debug_scopes(vec![(None, DebugScope {
                id: scope,
                parent: None,
                location: generated.clone(),
                kind: DebugScopeKind::Expansion {
                    name: "expansion_probe".into(),
                    kind: DebugExpansionKind::OrdinaryMacro,
                },
                owner: DebugSourceOwner::Authored,
                inlined_at: vec![DebugInlineLocation {
                    position: caller,
                    scope: None,
                    owner: DebugSourceOwner::Authored,
                }],
            })])
            .unwrap();
        builder.set_debug_location(jai_jir::DebugLocationOverride::At(
            jai_jir::DebugSourceLocation {
                position: generated.clone(),
                scope: Some(scope),
                owner: DebugSourceOwner::Expansion(scope),
            },
        ));
        let value = builder.append_load(entry, external, None).unwrap();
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
        let target = FrozenTarget::of(Target::LinuxX64);
        let options = LlvmCodegenOptions {
            optimization_level: crate::CodeGenLevel::Default,
            ..LlvmCodegenOptions::default()
        };
        let emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .with_debug_info(true)
                .with_debug_for_expansions(true)
                .with_optimization(&options)
                .with_debug_documents([(origin, "caller.jai"), (expansion, "generated.jai")].map(
                    |(span, path)| DebugSourceDocument {
                        source: std::sync::Arc::clone(span.source()),
                        path: path.into(),
                    },
                ))
                .unwrap();
        let bodies = [("probe", &function)];
        let (direct, ir) = standalone_object(&emitter, &bodies, &options);
        assert!(ir.contains("#dbg_value"), "{ir}");
        assert!(!ir.contains("asm sideeffect \"nop\""), "{ir}");
        {
            for marker in [
                "DebugA",
                "DebugB",
                "expansion_probe",
                "!DILocation",
                "inlinedAt:",
                "@.jai.debug.extern",
                "alias_in_debugger",
            ] {
                assert!(ir.contains(marker), "{marker} not found in {ir}");
            }
            let extern_slot = ir
                .lines()
                .find(|line| line.starts_with("@.jai.debug.extern"))
                .unwrap();
            assert_eq!(extern_slot.matches("!dbg !").count(), 2, "{extern_slot}");
        }
        {
            let bytes = direct;
            let object = object::File::parse(bytes.as_slice()).unwrap();
            for section in [".debug_info", ".debug_line"] {
                assert!(object.section_by_name(section).is_some());
            }
        }
    });
}

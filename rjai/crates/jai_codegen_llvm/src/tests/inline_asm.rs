use jai_semantic_model::Target;

use super::*;

// The instruction streams are x86-64. Keep testing object generation on ARM hosts.
fn x64_target() -> FrozenTarget {
    if cfg!(target_arch = "x86_64") {
        FrozenTarget::default()
    } else {
        FrozenTarget::of(Target::LinuxX64)
    }
}

fn check_object(target: &FrozenTarget, name: &str, bytes: &[u8], driver: &[u8]) {
    let file = object::File::parse(bytes).unwrap();
    assert_eq!(file.architecture(), object::Architecture::X86_64);
    if target.physical() != Target::HOST {
        return;
    }
    let root = jai_test_support::TestRoot::new(name);
    let source = root.join("main.c");
    let object = root.join("probe.o");
    let executable = root.join(format!("probe{}", std::env::consts::EXE_SUFFIX));
    std::fs::write(&source, driver).unwrap();
    std::fs::write(&object, bytes).unwrap();
    let mut cc = if cfg!(windows) {
        let mut clang = Command::new(jai_test_support::require_llvm_tool("clang"));
        clang.arg("-fuse-ld=lld");
        clang
    } else {
        Command::new(jai_test_support::require_host_tool("cc"))
    };
    let linked = cc
        .arg(source)
        .arg(object)
        .arg("-o")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(linked.status.success(), "{name}: {linked:?}");
    let ran = Command::new(executable).status().unwrap();
    assert_eq!(ran.code(), Some(0), "{name}: {ran:?}");
}

// Both fixtures inspect Linux x64 ELF, including on non-ELF hosts.
pub(super) fn disassemble_x64_elf(object: &std::path::Path) -> String {
    let objdump = jai_test_support::require_host_tool("objdump");
    let output = Command::new(objdump)
        .arg("-dr")
        .arg(object)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout)
        .unwrap()
        .replace("\r\n", "\n")
}

#[test]
fn inline_asm_register_and_memory_bindings_execute_at_o0_and_o2() {
    jai_base::run_on_compiler_stack(|| {
        let target = x64_target();
        let program = SourceProgram::build(b"probe :: () -> s32 #c_call { value: s64 = 5; #asm { add.q value, 1; } return cast(s32) value; }\n\
              memory_probe :: () -> s32 #c_call { value: s64 = 100; pointer := *value; #asm { add.q [pointer], 9; } return cast(s32) value; }", &["probe", "memory_probe"], target.physical());
        let function = program.body("probe");
        assert!(
            function.instructions.iter().any(|instruction| matches!(
                instruction.kind,
                jai_jir::InstructionKind::InlineAsm { .. }
            )),
            "{}",
            function.print()
        );
        let memory_function = program.body("memory_probe");
        let interners = program.image();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            interners.types(),
            interners.constants(),
            interners.aggregates(),
            &target,
        );
        let functions = [("probe", function), ("memory_probe", memory_function)];
        let driver = b"#include <stdint.h>\nextern int32_t probe(void);\nextern int32_t memory_probe(void);\nint main(void) { return probe() == 6 && memory_probe() == 109 ? 0 : 1; }\n";
        for optimization_level in [0u8, 2] {
            let options = LlvmCodegenOptions {
                optimization_level: optimization_level.try_into().unwrap(),
                ..LlvmCodegenOptions::default()
            };
            let object = { super::native::standalone_object(&emitter, &functions, &options).0 };
            check_object(
                &target,
                &format!("llvm-inline-asm-o{optimization_level}"),
                &object,
                driver,
            );
        }
    });
}

/// Keep a value live across a mixed raw instruction. The byte stream is
/// intentionally opaque: LLVM must honor all target register clobbers.
fn mixed_raw(bytes: Vec<u8>) -> (TypeInterner, ConstantInterner, Function) {
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let two = constants.intern(ConstantValue::Integer(2.into()));
    let mut b = FunctionBuilder::new(jai_jir::SignatureId(1329), ExecutableSignature {
        parameters: vec![ty],
        returns: vec![ty],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = b.create_block();
    let input = b
        .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let one = b.append_constant(entry, ty, one, None).unwrap();
    let before = b
        .append_binary(
            entry,
            ty,
            input,
            one,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    b.append_raw_bytes(entry, bytes, None).unwrap();
    let two = b.append_constant(entry, ty, two, None).unwrap();
    let after = b
        .append_binary(
            entry,
            ty,
            input,
            two,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let result = b
        .append_binary(
            entry,
            ty,
            before,
            after,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![result],
        },
        None,
    )
    .unwrap();
    (types, constants, b.finish().unwrap())
}

#[test]
fn mixed_raw_fragment_preserves_live_values_at_o2() {
    jai_base::run_on_compiler_stack(|| {
        let (types, constants, function) = mixed_raw(vec![0x90]);
        let aggregates = AggregateStore::new();
        let target = x64_target();
        let emitted =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .object_fixture(&[("probe", &function)], &LlvmCodegenOptions {
                    optimization_level: crate::CodeGenLevel::Default,
                    ..LlvmCodegenOptions::default()
                })
                .unwrap();
        assert!(
            emitted.ir.contains("asm sideeffect \".byte 0x90\", \"~{"),
            "{}",
            emitted.ir
        );
        for register in [
            "~{st(7)}", "~{mm7}", "~{k7}", "~{zmm31}", "~{bnd3}", "~{tmm7}",
        ] {
            assert!(emitted.ir.contains(register), "{register}\n{}", emitted.ir);
        }
        assert!(
            !emitted.ir.contains("~{rsp}") && !emitted.ir.contains("~{rbp}"),
            "{}",
            emitted.ir
        );
        let driver = b"#include <stdint.h>\nextern int32_t probe(int32_t);\nint main(void) { return probe(17) == 37 ? 0 : 1; }\n";
        check_object(&target, "llvm-mixed-raw", &emitted.object, driver);
    });
}

#[test]
fn mixed_raw_fragment_clobbers_arm64_register_files() {
    jai_base::run_on_compiler_stack(|| {
        let (types, constants, function) = mixed_raw(vec![0x1F, 0x20, 0x03, 0xD5]);
        let aggregates = AggregateStore::new();
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxArm64);
        let emitted =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .object_fixture(&[("probe", &function)], &LlvmCodegenOptions {
                    optimization_level: crate::CodeGenLevel::Default,
                    ..LlvmCodegenOptions::default()
                })
                .unwrap();
        for register in [
            "~{x30}", "~{v31}", "~{z31}", "~{p15}", "~{ffr}", "~{za}", "~{zt0}",
        ] {
            assert!(emitted.ir.contains(register), "{register}\n{}", emitted.ir);
        }
        assert!(!emitted.ir.contains("~{x29}") && !emitted.ir.contains("~{sp}"));
        let object = emitted.object;
        assert!(!object.is_empty());
    });
}

#[test]
fn whole_raw_body_reads_c_abi_pointer_arguments_at_o0_and_o2() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let pointer = types.intern(Type::Pointer {
            pointee: u64_ty,
            typed: false,
        });
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let target = x64_target();
        let signature = ExecutableSignature {
            parameters: vec![pointer, pointer],
            returns: Vec::new(),
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1_326), signature);
        let entry = builder.create_block();
        for _ in 0..2 {
            builder
                .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
                .unwrap();
        }
        // mov rax, [source]; mov [destination], rax. Win64 passes (rcx, rdx),
        // SysV passes (rdi, rsi).
        let (copy, expected) = if target.physical() == Target::WindowsX64 {
            (
                vec![0x48, 0x8B, 0x02, 0x48, 0x89, 0x01],
                ".byte 0x48, 0x8b, 0x02, 0x48, 0x89, 0x01",
            )
        } else {
            (
                vec![0x48, 0x8B, 0x06, 0x48, 0x89, 0x07],
                ".byte 0x48, 0x8b, 0x06, 0x48, 0x89, 0x07",
            )
        };
        builder.append_raw_bytes(entry, copy, None).unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        let function = builder.finish().unwrap();
        let emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
        let functions = [("copy_raw", &function)];
        let emitted = emitter.emit_module(&functions).unwrap();
        assert!(emitted.ir.contains("naked"), "{}", emitted.ir);
        assert!(emitted.ir.contains(expected), "{}", emitted.ir);
        assert!(!emitted.ir.contains("alloca"), "{}", emitted.ir);
        let driver = b"#include <stdint.h>\nextern void copy_raw(uint64_t *, const uint64_t *);\nint main(void) { uint64_t source = UINT64_C(0x1122334455667788), destination = 0; copy_raw(&destination, &source); return destination == source ? 0 : 1; }\n";
        for optimization_level in [0u8, 2] {
            let options = LlvmCodegenOptions {
                optimization_level: optimization_level.try_into().unwrap(),
                ..LlvmCodegenOptions::default()
            };
            let object = { super::native::standalone_object(&emitter, &functions, &options).0 };
            check_object(
                &target,
                &format!("llvm-raw-abi-entry-o{optimization_level}"),
                &object,
                driver,
            );
        }
    });
}

#[test]
fn whole_raw_and_no_call_bodies_preserve_direct_and_indirect_callers_at_o2() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let pointer = types.intern(Type::Pointer {
            pointee: s32,
            typed: false,
        });
        let mut constants = ConstantInterner::new();
        let answer = constants.intern(ConstantValue::Integer(17.into()));
        let raw_signature_id = jai_jir::SignatureId(1_327);
        let plain_raw_signature_id = jai_jir::SignatureId(1_329);
        let caller_signature_id = jai_jir::SignatureId(1_328);
        let raw_signature = ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut raw_builder = FunctionBuilder::new(raw_signature_id, raw_signature.clone());
        raw_builder.set_policy(jai_base::ProcedurePolicy::NoCall);
        let raw_entry = raw_builder.create_block();
        raw_builder
            .append_raw_bytes(raw_entry, vec![0xC3], None)
            .unwrap();
        raw_builder
            .set_terminator(raw_entry, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        let raw = raw_builder.finish().unwrap();
        let mut plain_raw_builder =
            FunctionBuilder::new(plain_raw_signature_id, raw_signature.clone());
        plain_raw_builder.set_policy(jai_base::ProcedurePolicy::Ordinary(
            jai_base::Inlining::Always,
        ));
        let plain_raw_entry = plain_raw_builder.create_block();
        plain_raw_builder
            .append_raw_bytes(plain_raw_entry, vec![0x90], None)
            .unwrap();
        plain_raw_builder
            .set_terminator(
                plain_raw_entry,
                Terminator::Return { values: Vec::new() },
                None,
            )
            .unwrap();
        let plain_raw = plain_raw_builder.finish().unwrap();

        let caller_signature = ExecutableSignature {
            returns: vec![s32],
            ..raw_signature.clone()
        };
        let mut caller_builder = FunctionBuilder::new(caller_signature_id, caller_signature);
        caller_builder.register_signature(raw_signature_id, raw_signature.clone());
        caller_builder.register_signature(plain_raw_signature_id, raw_signature);
        let caller_entry = caller_builder.create_block();
        let raw_pointer = caller_builder
            .append_function_ref(
                caller_entry,
                pointer,
                "raw_no_call",
                raw_signature_id,
                None,
                None,
            )
            .unwrap();
        caller_builder
            .append_call(
                caller_entry,
                jai_jir::Callee::Indirect {
                    value: raw_pointer,
                    signature: raw_signature_id,
                },
                Vec::new(),
                None,
                jai_base::Inlining::Always,
            )
            .unwrap();
        caller_builder
            .append_call(
                caller_entry,
                jai_jir::Callee::Direct {
                    symbol: "raw_plain".into(),
                    signature: plain_raw_signature_id,
                },
                Vec::new(),
                None,
                jai_base::Inlining::Always,
            )
            .unwrap();
        caller_builder
            .append_call(
                caller_entry,
                jai_jir::Callee::Direct {
                    symbol: "raw_no_call".into(),
                    signature: raw_signature_id,
                },
                Vec::new(),
                None,
                jai_base::Inlining::Never,
            )
            .unwrap();
        let result = caller_builder
            .append_constant(caller_entry, s32, answer, None)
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

        let aggregates = AggregateStore::new();
        let target = x64_target();
        let emitted =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .object_fixture(
                    &[
                        ("caller", &caller),
                        ("raw_no_call", &raw),
                        ("raw_plain", &plain_raw),
                    ],
                    &LlvmCodegenOptions {
                        optimization_level: crate::CodeGenLevel::Default,
                        ..LlvmCodegenOptions::default()
                    },
                )
                .unwrap();
        assert!(!emitted.ir.contains("alwaysinline"), "{}", emitted.ir);
        let driver = b"#include <stdint.h>\nextern int32_t caller(void);\nint main(void) { return caller() == 17 ? 0 : 1; }\n";
        check_object(
            &target,
            "llvm-no-call-continuation",
            &emitted.object,
            driver,
        );
    });
}

#[test]
fn private_ymm_temporaries_stay_inside_the_authored_kernel() {
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let program=SourceProgram::build(b"kernel :: (p: *u32, q: *u32) #c_call { #asm AVX2 { movups.y v:, [p]; movups.y w:, [q]; paddd.y v,v,w; movups.y [p],v; } }", &["kernel"],target.physical());
    let image = program.image();
    let emitter = LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &target,
    );
    let (bytes, ir) = super::native::standalone_object(
        &emitter,
        &[("kernel", program.body("kernel"))],
        &LlvmCodegenOptions {
            optimization_level: crate::CodeGenLevel::Default,
            ..Default::default()
        },
    );
    assert!(!ir.contains(".jai.asm.avx"), "{ir}");
    let root = jai_test_support::TestRoot::new("wide-scratch");
    let obj = root.join("kernel.o");
    std::fs::write(&obj, bytes).unwrap();
    let disassembly = disassemble_x64_elf(&obj);
    let asm = disassembly
        .split_once("<kernel>:")
        .unwrap()
        .1
        .split("\n\n")
        .next()
        .unwrap();
    assert!(
        asm.contains("vpaddd")
            && asm.contains("%ymm")
            && !asm.contains("call")
            && !asm.contains("(%rsp)"),
        "{asm}"
    );
}

use std::process::Command;

use super::*;

#[test]
fn emitted_scalar_ir_is_accepted_by_clang_when_available() {
    jai_test_support::require_llvm_tools(&["clang"]);
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let constant = constants.intern(ConstantValue::Integer(7.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(2), signature);
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s32, constant, None).unwrap();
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
    .emit_module(&[("probe", &function)])
    .unwrap();
    let root = jai_test_support::TestRoot::new("codegen-llvm-clang-ir");
    let path = root.join("path.ll");
    std::fs::write(&path, ir.ir.as_bytes()).unwrap();
    let object = path.with_extension("o");
    let status = Command::new(jai_test_support::require_llvm_tool("clang"))
        .args(["--target=x86_64-unknown-linux-gnu", "-x", "ir", "-c"])
        .arg(&path)
        .arg("-o")
        .arg(&object)
        .status()
        .unwrap();
    assert!(status.success());
}

fn text_section(target: &FrozenTarget) -> &'static str {
    if target.physical().os() == jai_semantic_model::TargetOs::Macos {
        "__text"
    } else {
        ".text"
    }
}

#[test]
fn in_process_toolchain_verifies_ir_and_emits_an_object() {
    let toolchain = required_toolchain();
    assert!(
        toolchain
            .verify_ir(&EmittedLlvmModule::without_snapshot_requirements(
                "define i32 @verified() { ret i32 0 }\n",
            ))
            .is_ok()
    );
    assert!(matches!(
        toolchain.verify_ir(&EmittedLlvmModule::without_snapshot_requirements(
            "define i32 @broken( { ret i32 0 }\n",
        )),
        Err(CodegenError::Llvm { message }) if message.contains("expected type")
    ));

    let root = jai_test_support::TestRoot::new("codegen-llvm-object");
    let object = root.join("object.o");
    let target = FrozenTarget::default();
    toolchain
        .compile_ir_to_object(
            &EmittedLlvmModule::without_snapshot_requirements(format!(
                "target triple = \"{}\"\ndefine i32 @answer() {{ ret i32 7 }}\n",
                target.codegen_triple()
            )),
            &object,
            &target,
        )
        .unwrap();
    let bytes = std::fs::read(&object).unwrap();
    let file = object::File::parse(bytes.as_slice()).unwrap();
    let text = file
        .section_by_name(text_section(&target))
        .expect("object has a text section");
    assert!(!text.data().unwrap().is_empty());
}

// An explicit LLVM module triple must match the admitted target exactly.
#[test]
fn object_compilation_rejects_an_ir_triple_different_from_the_frozen_target() {
    let root = jai_test_support::TestRoot::new("codegen-llvm-target-mismatch");
    let object = root.join("mismatch.o");
    let ir = "target triple = \"x86_64-unknown-linux-gnu\"\ndefine void @entry() { ret void }\n";
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64);
    let error = required_toolchain()
        .compile_ir_to_object(
            &EmittedLlvmModule::without_snapshot_requirements(ir),
            &object,
            &target,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        CodegenError::InvalidFunction(message)
            if message.contains("x86_64-unknown-linux-gnu")
                && message.contains("x86_64-pc-windows-msvc")
    ));
}

#[test]
fn position_independent_codegen_uses_got_relative_relocations() {
    let root = jai_test_support::TestRoot::new("codegen-llvm-pic-relocation");
    let object_path = root.join("pic.o");
    let module = EmittedLlvmModule::without_snapshot_requirements(
        r#"
target triple = "x86_64-unknown-linux-gnu"
@external_value = external global i32
define i32 @read_external_value() {
entry:
  %value = load i32, ptr @external_value, align 4
  ret i32 %value
}
"#,
    );
    required_toolchain()
        .compile_ir_to_object_with_options(
            &module,
            &object_path,
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
            &LlvmCodegenOptions {
                relocation: RelocationModel::PositionIndependent,
                ..LlvmCodegenOptions::default()
            },
        )
        .unwrap();

    let bytes = std::fs::read(object_path).unwrap();
    let object = object::File::parse(bytes.as_slice()).unwrap();
    let text = object
        .section_by_name(".text")
        .expect("object has a text section");
    assert!(
        text.relocations()
            .any(|(_, relocation)| relocation.kind() == object::RelocationKind::GotRelative),
        "PIC code loads a preemptable external through the global offset table"
    );
}

#[test]
fn linux_hosted_startup_links_an_authored_c_main_without_a_rust_runtime_archive() {
    if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        return;
    }
    let root = jai_test_support::TestRoot::new("llvm-hosted-runtime-free");
    let startup_object = root.join("startup.o");
    let main_source = root.join("main.c");
    let main_object = root.join("main.o");
    let executable = root.join("program");
    let target = jai_semantic_model::FrozenTarget::default();
    let ir = NativeHostedStartup::for_external_main()
        .emit_llvm_ir(&target)
        .unwrap();
    assert!(!ir.contains("define i32 @main("), "{ir}");
    assert!(!ir.contains("@jai_runtime_hosted_argc"), "{ir}");
    std::fs::write(
        &startup_object,
        NativeHostedStartup::for_external_main()
            .compile_object(&required_toolchain(), &target, &Default::default())
            .unwrap(),
    )
    .unwrap();
    std::fs::write(
        &main_source,
        r#"#include <string.h>
int main(int argc, char **argv) {
    return argc == 3 && argv != 0 &&
        strcmp(argv[1], "one") == 0 && strcmp(argv[2], "two") == 0 ? 0 : 1;
}
"#,
    )
    .unwrap();
    let compile = Command::new(jai_test_support::require_host_tool("cc"))
        .arg("-c")
        .arg(&main_source)
        .arg("-o")
        .arg(&main_object)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "C main fixture compilation failed:\n{}",
        String::from_utf8_lossy(&compile.stderr)
    );
    let linker = jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"));
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        target.clone(),
    );
    let mut hosted = jai_link::StartupPlan::c_runtime();
    hosted.objects.push(startup_object);
    plan.startup = Some(hosted);
    plan.objects.push(main_object);
    let runtime = linker.runtime_link_inputs(&plan).unwrap();
    assert!(runtime.archives.is_empty());
    assert!(runtime.libraries.is_empty());
    linker.link(&plan).unwrap();
    assert!(
        Command::new(&executable)
            .args(["one", "two"])
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn linux_startup_process_policy_emits_in_the_loader_run_section() {
    let startup = NativeHostedStartup::for_external_main();
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let ir = startup.emit_llvm_ir(&target).unwrap();
    assert!(ir.contains("section \".init_array\""), "{ir}");
    assert!(!ir.contains("define i32 @main("), "{ir}");
    assert!(!ir.contains("@llvm.global_ctors"), "{ir}");

    for optimization_level in [crate::CodeGenLevel::None, crate::CodeGenLevel::Default] {
        let options = crate::LlvmCodegenOptions {
            optimization_level,
            ..Default::default()
        };
        let bytes = startup
            .compile_object(&required_toolchain(), &target, &options)
            .unwrap();
        let file = object::File::parse(bytes.as_slice()).unwrap();
        let init_array = file
            .section_by_name(".init_array")
            .unwrap_or_else(|| panic!("missing .init_array at {optimization_level:?}"));
        assert_eq!(init_array.data().unwrap().len(), 8);
        assert_eq!(init_array.relocations().count(), 1);
        assert!(
            file.section_by_name(".ctors").is_none(),
            "startup object must use .init_array"
        );
    }
}

#[test]
fn native_hosted_startup_rejects_wasm_and_freestanding_triples() {
    let startup = NativeHostedStartup::for_external_main();
    let wasm = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    assert!(matches!(
        startup.emit_llvm_ir(&wasm),
        Err(CodegenError::InvalidFunction(message)) if message.contains(wasm.codegen_triple())
    ));

    let freestanding = jai_semantic_model::FrozenTarget::resolve(
        jai_semantic_model::Target::LinuxX64,
        Some("x86_64-unknown-none"),
        jai_semantic_model::TargetDelivery::Hosted,
    )
    .unwrap();
    assert!(matches!(
        startup.emit_llvm_ir(&freestanding),
        Err(CodegenError::InvalidFunction(message)) if message.contains("x86_64-unknown-none")
    ));
}

#[test]
fn linux_aarch64_hosted_startup_uses_target_aware_tls() {
    let root = jai_test_support::TestRoot::new("llvm-linux-aarch64-startup");
    let object = root.join("startup.o");
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxArm64);
    let ir = NativeHostedStartup::for_external_main()
        .emit_llvm_ir(&target)
        .unwrap();
    assert!(ir.contains("target triple = \"aarch64-unknown-linux-gnu\""));
    assert!(ir.contains("@jai_current_context = weak thread_local(initialexec) global ptr null"));
    assert!(!ir.contains("module asm"));
    std::fs::write(
        &object,
        NativeHostedStartup::for_external_main()
            .compile_object(&required_toolchain(), &target, &Default::default())
            .unwrap(),
    )
    .unwrap();
    let bytes = std::fs::read(object).unwrap();
    let file = object::File::parse(bytes.as_slice()).unwrap();
    assert_eq!(file.architecture(), object::Architecture::Aarch64);
}

#[test]
fn direct_context_storage_emits_no_hosted_main_or_initializers() {
    let target = jai_semantic_model::FrozenTarget::default();
    let ir = NativeHostedStartup::context_storage_only()
        .emit_llvm_ir(&target)
        .unwrap();
    assert!(
        ir.contains("@jai_current_context = weak thread_local global ptr null"),
        "{ir}"
    );
    assert!(!ir.contains("@__jai_init_array"));
    assert!(!ir.contains("define i32 @main("));
    assert!(!ir.contains("@jai_context_stack"));
    assert!(!ir.contains("@signal"));
}

#[test]
fn linked_context_support_runs_from_shared_object_and_archive_hosts() {
    let root = jai_test_support::TestRoot::new("llvm-link-context-support");
    let object = root.join("linked.o");
    // The reader and C hosts exercise ELF dynamic TLS and the Linux loader.
    let target = if cfg!(target_os = "linux") {
        FrozenTarget::default()
    } else {
        FrozenTarget::of(jai_semantic_model::Target::LinuxX64)
    };
    let module = EmittedLlvmModule::without_snapshot_requirements(format!(
        r#"
target triple = "{}"
@jai_current_context = external thread_local global ptr
define ptr @read_current_context() {{
entry:
  %context = load ptr, ptr @jai_current_context, align 8
  ret ptr %context
}}
"#,
        target.codegen_triple()
    ));
    let toolchain = required_toolchain();
    let llvm = toolchain.prepare_process(LlvmOutputFormat::Object).unwrap();
    let context = llvm.context().unwrap();
    let linked = context
        .parse_ir(&module.ir, "hand-written TLS reader")
        .unwrap()
        .link(
            NativeHostedStartup::context_storage_only()
                .build(&context, &target)
                .unwrap(),
        )
        .unwrap();
    linked.verify().unwrap();
    let linked_ir = linked.print_ir().unwrap();
    assert!(linked_ir.contains("@jai_current_context = weak thread_local global ptr null"));
    assert!(
        !linked_ir.contains("@jai_current_context = external thread_local"),
        "{ir}",
        ir = linked_ir
    );
    assert!(!linked_ir.contains("@__jai_init_array"));
    assert!(!linked_ir.contains("define i32 @main("));
    let (bytes, _) = toolchain
        .compile_module(
            &llvm,
            linked,
            vec![],
            &target,
            &LlvmCodegenOptions {
                relocation: jai_llvm::RelocationModel::PositionIndependent,
                ..Default::default()
            },
            LlvmOutputFormat::Object,
            &[],
        )
        .unwrap();
    std::fs::write(&object, bytes).unwrap();
    let bytes = std::fs::read(&object).unwrap();
    let file = object::File::parse(bytes.as_slice()).unwrap();
    assert!(
        file.symbols()
            .any(|symbol| symbol.name().ok() == Some("jai_current_context")),
        "compiled support omitted its Context TLS symbol"
    );

    if !cfg!(target_os = "linux") {
        return;
    }
    let shared_library = root.join("libcontext.so");
    let archive = root.join("libcontext.a");
    let host_source = root.join("host.c");
    let host_source_text = r#"
#define _POSIX_C_SOURCE 200809L
#include <dlfcn.h>
#include <stdint.h>
#include <unistd.h>

int main(int argc, char **argv) {
    alarm(10);
#ifdef RUNTIME_LINKED
    if (argc != 1) return 1;
    (void)argv;
    void *module = RTLD_DEFAULT;
#else
    if (argc != 2) return 2;
    void *module = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (module == 0) return 3;
#endif
    void *(*read_context)(void) = (void *(*)(void))dlsym(module, "read_current_context");
    void **current_context = (void **)dlsym(module, "jai_current_context");
    if (read_context == 0 || current_context == 0 || *current_context != 0 ||
        read_context() != 0) return 4;
    int32_t context = 7;
    *current_context = &context;
    if (*current_context != &context || read_context() != &context) return 5;
#ifndef RUNTIME_LINKED
    if (dlclose(module) != 0) return 6;
#endif
    return 0;
}
"#;
    std::fs::write(&host_source, host_source_text).unwrap();
    let cc = jai_test_support::require_host_tool("cc");
    let compile = |host: &std::path::Path, linked: bool, input: &std::path::Path| {
        let mut command = Command::new(&cc);
        command.args(["-std=c11", "-Wall", "-Wextra", "-rdynamic"]);
        if linked {
            command.arg("-DRUNTIME_LINKED").arg(&host_source);
            if input.extension().is_some_and(|extension| extension == "a") {
                command
                    .args(["-Wl,--whole-archive"])
                    .arg(input)
                    .args(["-Wl,--no-whole-archive"]);
            } else {
                command.arg(input);
            }
        } else {
            command.arg(&host_source);
        }
        command.args(["-ldl", "-o"]).arg(host);
        let output = command.output().expect("compile Context C host");
        assert!(
            output.status.success(),
            "C host compilation failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    let run = |host: &std::path::Path, shared: bool| {
        let mut command = Command::new(host);
        if shared {
            command.arg(&shared_library);
        }
        let output = command.output().expect("run Context C host");
        assert_eq!(
            output.status.code(),
            Some(0),
            "C host failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };

    let shared_link = Command::new(&cc)
        .args(["-shared"])
        .arg(&object)
        .args(["-o"])
        .arg(&shared_library)
        .output()
        .unwrap();
    assert!(
        shared_link.status.success(),
        "build shared Context control failed:\n{}",
        String::from_utf8_lossy(&shared_link.stderr)
    );
    let archive_output = Command::new(jai_test_support::require_host_tool("ar"))
        .args(["rcsD"])
        .arg(&archive)
        .arg(&object)
        .output()
        .unwrap();
    assert!(
        archive_output.status.success(),
        "build Context archive control failed:\n{}",
        String::from_utf8_lossy(&archive_output.stderr)
    );

    let shared_host = root.join("shared-host");
    compile(&shared_host, false, &shared_library);
    run(&shared_host, true);
    let object_host = root.join("object-host");
    compile(&object_host, true, &object);
    run(&object_host, false);
    let archive_host = root.join("archive-host");
    compile(&archive_host, true, &archive);
    run(&archive_host, false);
}

#[test]
fn linking_ir_modules_preserves_all_snapshot_requirements() {
    let toolchain = required_toolchain();
    let mut destination = EmittedLlvmModule::without_snapshot_requirements(
        "target triple = \"x86_64-unknown-linux-gnu\"\ndefine i32 @destination() { ret i32 1 }\n",
    );
    let mut source = EmittedLlvmModule::without_snapshot_requirements(
        "target triple = \"x86_64-unknown-linux-gnu\"\ndefine i32 @source() { ret i32 2 }\n",
    );
    let requirement = jai_runtime_abi::snapshot::Requirement {
        fingerprint: [7; 32],
        fragment_count: 1,
        logical_bytes: 8,
        physical_bytes: 16,
    };
    let other_requirement = jai_runtime_abi::snapshot::Requirement {
        fingerprint: [9; 32],
        fragment_count: 2,
        logical_bytes: 32,
        physical_bytes: 48,
    };
    destination.snapshot_requirements = vec![requirement, requirement];
    source.snapshot_requirements = vec![other_requirement, requirement];

    let linked = toolchain.link_ir_modules(&destination, &source).unwrap();
    assert_eq!(linked.snapshot_requirements, vec![
        requirement,
        requirement,
        other_requirement,
        requirement
    ]);
}

#[test]
fn native_context_definitions_coalesce_independently() {
    use jai_semantic_model::{FrozenTarget, ObjectFormat, Target};
    for physical in [
        Target::LinuxArm64,
        Target::WindowsX64,
        Target::WindowsArm64,
        Target::MacosX64,
        Target::MacosArm64,
    ] {
        let target = FrozenTarget::of(physical);
        for startup in [
            NativeHostedStartup::for_external_main(),
            NativeHostedStartup::direct_context_runtime(),
            NativeHostedStartup::context_storage_only(),
        ] {
            let ir = startup.emit_llvm_ir(&target).unwrap();
            for name in [
                "jai_current_context",
                "jai_context_depth",
                "jai_context_stack",
                "jai_runtime_push_context",
                "jai_runtime_pop_context",
                "jai_runtime_current_context",
            ] {
                let definition = ir.lines().find(|line| {
                    line.starts_with(&format!("@{name} = weak "))
                        || (line.starts_with("define weak ") && line.contains(&format!("@{name}(")))
                });
                let present = startup != NativeHostedStartup::context_storage_only()
                    || name == "jai_current_context";
                assert_eq!(definition.is_some(), present, "{name}: {ir}");
                let comdat = physical.object_format() != ObjectFormat::MachO;
                assert_eq!(
                    ir.contains(&format!("${name} = comdat any")),
                    present && comdat,
                    "{ir}"
                );
                if let Some(line) = definition {
                    assert_eq!(line.contains("comdat"), comdat, "{line}");
                }
            }
        }
    }
}

#[test]
fn direct_context_runtime_emits_hooks_without_hosted_initializers() {
    let target = jai_semantic_model::FrozenTarget::default();
    let ir = NativeHostedStartup::context_runtime_only()
        .emit_llvm_ir(&target)
        .unwrap();
    assert!(ir.contains("define weak void @jai_runtime_push_context(ptr %0)"));
    assert!(ir.contains("define weak void @jai_runtime_pop_context()"));
    assert!(!ir.contains("@__jai_init_array"));
    assert!(!ir.contains("define i32 @main("));
    assert!(!ir.contains("@signal"));
}

#[test]
fn freestanding_aarch64_context_runtime_has_no_hosted_exit_dependency() {
    use object::{Object, ObjectSymbol};

    let target = jai_semantic_model::FrozenTarget::resolve(
        jai_semantic_model::Target::LinuxArm64,
        Some("aarch64-unknown-none"),
        jai_semantic_model::TargetDelivery::Artifact,
    )
    .unwrap();
    let bytes = NativeHostedStartup::context_runtime_only()
        .compile_object(&required_toolchain(), &target, &Default::default())
        .unwrap();
    let object = object::File::parse(bytes.as_slice()).unwrap();
    assert_eq!(object.architecture(), object::Architecture::Aarch64);
    assert!(
        object
            .symbols()
            .all(|symbol| !symbol.is_undefined() || symbol.name().ok() != Some("exit"))
    );
    assert!(object.symbols().any(|symbol| {
        !symbol.is_undefined() && symbol.name().ok() == Some("jai_runtime_current_context")
    }));
}

#[test]
fn direct_objects_do_not_require_host_memory_routines() {
    jai_base::run_on_compiler_stack(|| {
        // A Linux triple does not imply a hosted startup. Both the return
        // and the assignment must tolerate overlapping ranges.
        let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let roots = ["fetch", "move_packet", "fill", "shift"];
        let program = SourceProgram::build(
            br#"
                shift :: (dest: *void, src: *void, count: s64) #c_call {
                    move_bytes :: (*void, *void, s64) #no_context #intrinsic "memmove";
                    move_bytes(dest, src, count);
                }
                Packet :: struct { payload: [225]u8; }
                fetch :: (slot: *Packet) -> Packet #c_call { return slot.*; }
                move_packet :: (dest: *Packet, src: *Packet) #c_call { dest.* = src.*; }
                fill :: (dest: *u8, n: int) #c_call #no_abc #no_aoc {
                    for i: 0..n-1 dest[i] = 33;
                }
            "#,
            &roots,
            target.physical(),
        );
        let image = program.image();
        let functions = roots.map(|name| (name, program.body(name)));
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_null_pointer_check(false);
        for optimization_level in [0u8, 2] {
            let module = emitter
                .object_fixture(&functions, &LlvmCodegenOptions {
                    optimization_level: optimization_level.try_into().unwrap(),
                    ..Default::default()
                })
                .unwrap();
            let object = object::File::parse(module.object.as_slice()).unwrap();
            for symbol in object.symbols().filter(|s| s.is_undefined()) {
                let name = symbol.name().unwrap();
                assert!(
                    !matches!(name, "memmove" | "memset" | "memcpy"),
                    "O{optimization_level} imports {name}: {module}"
                );
            }
        }
        let hosted = emitter
            .with_bulk_memory(true)
            .emit_module(&functions)
            .unwrap();
        let assignment = hosted
            .split_once("@move_packet(")
            .unwrap()
            .1
            .split_once("\n}")
            .unwrap()
            .0;
        assert!(
            assignment.contains("call void @llvm.memmove.")
                && !assignment.contains("call void @llvm.memcpy."),
            "{assignment}"
        );
    });
}

#[test]
fn freestanding_generated_functions_do_not_acquire_a_libc_fill() {
    use object::{Object, ObjectSymbol};
    let target = jai_semantic_model::FrozenTarget::resolve(
        jai_semantic_model::Target::LinuxArm64,
        Some("aarch64-unknown-none"),
        jai_semantic_model::TargetDelivery::Artifact,
    )
    .unwrap();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(991), signature);
    let entry = builder.create_block();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let generated =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[("probe", &function)])
            .unwrap();
    assert!(generated.contains("\"no-builtins\""), "{generated}");

    let body = r#"
target triple = "aarch64-unknown-none"
define ptr @fill(ptr %p, i8 %byte, i64 %n) #0 {
entry:
  br label %loop
loop:
  %i = phi i64 [ 0, %entry ], [ %next, %body ]
  %more = icmp ult i64 %i, %n
  br i1 %more, label %body, label %done
body:
  %q = getelementptr i8, ptr %p, i64 %i
  store i8 %byte, ptr %q
  %next = add i64 %i, 1
  br label %loop
done:
  ret ptr %p
}
"#;
    let imports_memset = |attributes: &str| {
        let ir = format!("{body}\nattributes #0 = {{ {attributes} }}\n");
        let (bytes, _) = required_toolchain()
            .compile_ir_to_bytes_with_options(
                &EmittedLlvmModule::without_snapshot_requirements(ir),
                &target,
                &LlvmCodegenOptions {
                    optimization_level: crate::CodeGenLevel::Default,
                    ..LlvmCodegenOptions::default()
                },
                LlvmOutputFormat::Object,
                &[],
            )
            .unwrap();
        let object = object::File::parse(bytes.as_slice()).unwrap();
        object
            .symbols()
            .any(|symbol| symbol.is_undefined() && symbol.name().ok() == Some("memset"))
    };
    assert!(
        imports_memset("nobuiltin"),
        "control must expose the synthesized libc call"
    );
    assert!(!imports_memset("nobuiltin \"no-builtins\""));
}

#[test]
fn bitcode_is_written_from_the_in_process_module() {
    let root = jai_test_support::TestRoot::new("codegen-llvm-bitcode");
    let output = root.join("output.bc");
    required_toolchain()
        .compile_ir_to_bitcode_with_options(
            &EmittedLlvmModule::without_snapshot_requirements(
                "target triple = \"x86_64-unknown-linux-gnu\"\ndefine i32 @answer() { ret i32 7 }\n",
            ),
            &output,
            &LlvmCodegenOptions {
                verify_input: true,
                ..LlvmCodegenOptions::default()
            },
        )
        .unwrap();
    let bitcode = std::fs::read(output).unwrap();
    assert!(bitcode.starts_with(b"BC\xc0\xde"));
}

#[test]
fn size_optimization_levels_emit_objects() {
    let root = jai_test_support::TestRoot::new("codegen-llvm-size-levels");
    let target = FrozenTarget::default();
    let ir = format!(
        "target triple = \"{}\"\ndefine i64 @answer(i64 %value) {{ %result = add i64 %value, 1\n ret i64 %result }}\n",
        target.codegen_triple()
    );
    let ir = EmittedLlvmModule::without_snapshot_requirements(ir);
    for (size_level, suffix) in [(1u8, "os"), (2, "oz")] {
        let dump = root.join(format!("{suffix}.ll"));
        let (bytes, _) = required_toolchain()
            .compile_ir_to_bytes_with_options(
                &ir,
                &target,
                &LlvmCodegenOptions {
                    passes: crate::PassOptions {
                        size_optimization: size_level.try_into().unwrap(),
                        ..Default::default()
                    },
                    ..LlvmCodegenOptions::default()
                },
                LlvmOutputFormat::Object,
                &[LlvmDumpRequest {
                    path: dump.clone(),
                    format: LlvmDumpFormat::Ir,
                    stage: LlvmDumpStage::AfterOptimization,
                }],
            )
            .unwrap();
        let object = object::File::parse(bytes.as_slice()).unwrap();
        assert!(
            !object
                .section_by_name(text_section(&target))
                .unwrap()
                .data()
                .unwrap()
                .is_empty()
        );
        let optimized = std::fs::read_to_string(dump).unwrap();
        let attributes = optimized
            .lines()
            .find(|line| line.starts_with("attributes #"))
            .unwrap();
        assert!(attributes.contains("optsize"), "{optimized}");
        assert_eq!(
            attributes.contains("minsize"),
            size_level == 2,
            "{optimized}"
        );
    }
}

#[test]
fn in_process_pipeline_inlines_and_honors_noinline() {
    let objdump = jai_test_support::require_host_tool("objdump");
    let ir = r#"
target triple = "x86_64-pc-linux-gnu"
define i64 @add_one(i64 %x) {
entry:
  %result = add i64 %x, 1
  ret i64 %result
}
define i64 @caller(i64 %x) {
entry:
  %result = call i64 @add_one(i64 %x)
  ret i64 %result
}
    "#;
    let ir = EmittedLlvmModule::without_snapshot_requirements(ir);
    let root = jai_test_support::TestRoot::new("llvm-module-inlining");
    let disassemble = |name: &str, options: &LlvmCodegenOptions| {
        let object = root.join(format!("{name}.o"));
        required_toolchain()
            .compile_ir_to_object_with_options(
                &ir,
                &object,
                &jai_semantic_model::FrozenTarget::resolve(
                    jai_semantic_model::Target::LinuxX64,
                    Some("x86_64-pc-linux-gnu"),
                    jai_semantic_model::TargetDelivery::Hosted,
                )
                .unwrap(),
                options,
            )
            .unwrap();
        let output = Command::new(&objdump)
            .args(["-dr"])
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "objdump failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .unwrap()
            .replace("\r\n", "\n")
    };
    let caller_body = |disassembly: &str| {
        disassembly
            .split_once("<caller>:")
            .expect("object contains the caller symbol")
            .1
            .split("\n\n")
            .next()
            .expect("caller has a disassembly body")
            .to_owned()
    };

    let optimized = disassemble("optimized", &LlvmCodegenOptions {
        optimization_level: crate::CodeGenLevel::Default,
        ..LlvmCodegenOptions::default()
    });
    assert!(
        optimized.contains("<add_one>:"),
        "the external add_one definition must remain available"
    );
    assert!(
        !caller_body(&optimized).contains("add_one"),
        "O2 did not inline the small module-local call:\n{optimized}"
    );

    let no_inline = disassemble("no-inline", &LlvmCodegenOptions {
        optimization_level: crate::CodeGenLevel::Default,
        passes: crate::PassOptions {
            disable_inlining: true,
            ..Default::default()
        },
        ..LlvmCodegenOptions::default()
    });
    assert!(
        caller_body(&no_inline).contains("add_one"),
        "disable_inlining must preserve the call:\n{no_inline}"
    );

    let unoptimized = disassemble("unoptimized", &LlvmCodegenOptions::default());
    assert!(
        caller_body(&unoptimized).contains("add_one"),
        "optimization level 0 must leave the call out of line:\n{unoptimized}"
    );
}

#[test]
fn function_sections_are_assigned_by_the_in_process_target_machine() {
    let ir = r#"
target triple = "x86_64-unknown-linux-gnu"
define void @first() {
entry:
  ret void
}
define void @second() {
entry:
  ret void
}
"#;
    let root = jai_test_support::TestRoot::new("llvm-function-sections");
    let object = root.join("sections.o");
    required_toolchain()
        .compile_ir_to_object_with_options(
            &EmittedLlvmModule::without_snapshot_requirements(ir),
            &object,
            &FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
            &LlvmCodegenOptions {
                passes: crate::PassOptions {
                    function_sections: true,
                    ..Default::default()
                },
                ..LlvmCodegenOptions::default()
            },
        )
        .unwrap();
    let bytes = std::fs::read(&object).unwrap();
    let file = object::File::parse(bytes.as_slice()).unwrap();
    let sections = file
        .sections()
        .map(|section| section.name().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert!(sections.iter().any(|name| name == ".text.first"));
    assert!(sections.iter().any(|name| name == ".text.second"));
}

// Wasm function sections come from the WebAssembly object writer.
#[test]
fn wasm_function_sections_use_the_webassembly_object_writer() {
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let ir = format!(
        "target triple = \"{}\"\ndefine void @first() {{ ret void }}\ndefine void @second() {{ ret void }}\n",
        target.codegen_triple()
    );
    let root = jai_test_support::TestRoot::new("codegen-llvm-wasm-function-sections");
    let object = root.join("functions.o");
    required_toolchain()
        .compile_ir_to_object_with_options(
            &EmittedLlvmModule::without_snapshot_requirements(ir),
            &object,
            &target,
            &LlvmCodegenOptions {
                verify_input: true,
                passes: crate::PassOptions {
                    function_sections: true,
                    ..Default::default()
                },
                ..LlvmCodegenOptions::default()
            },
        )
        .unwrap();
    let bytes = std::fs::read(&object).unwrap();
    assert!(bytes.starts_with(b"\0asm"), "not a WebAssembly object");
}

#[test]
fn generated_noredzone_attribute_is_accepted_by_in_process_codegen() {
    let root = jai_test_support::TestRoot::new("no-red-zone");
    let object = root.join("output.o");
    let aggregates = AggregateStore::new();
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(990), signature);
    let entry = builder.create_block();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    use jai_semantic_model::Target;
    for target in [
        Target::LinuxX64,
        Target::LinuxArm64,
        Target::MacosX64,
        Target::MacosArm64,
    ] {
        let ir = LlvmModuleEmitter::new_with_aggregates(
            &types,
            &constants,
            &aggregates,
            &jai_semantic_model::FrozenTarget::of(target),
        )
        .with_disable_redzone(true)
        .object_fixture(&[("kernel", &function)], &LlvmCodegenOptions::default())
        .unwrap();
        assert!(
            ir.contains(r#"attributes #0 = { noredzone "no-builtins" "probe-stack"="inline-asm" "stack-probe-size"="4096" }"#),
            "IR must retain the builtin boundary and stack probes with LLVM's no-red-zone enum attribute: {ir}"
        );
        assert!(!ir.contains("no-red-zone"), "IR: {ir}");
        std::fs::write(&object, &ir.object).unwrap();
        assert!(std::fs::metadata(&object).unwrap().len() > 0);
    }
}

#[test]
fn redzone_bytes_respects_target_option_on_a_guarded_alternate_stack() {
    if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        return;
    }

    let root = jai_test_support::TestRoot::new("llvm-redzone-alternate-stack");
    let ir = r#"
target triple = "x86_64-unknown-linux-gnu"
@redzone_bytes_address = external global i64
@redzone_bytes_stack_pointer = external global i64

define i64 @redzone_bytes() {
entry:
  %bytes = alloca [16 x i8], align 8
  %first = getelementptr inbounds [16 x i8], ptr %bytes, i64 0, i64 0
  %last = getelementptr inbounds [16 x i8], ptr %bytes, i64 0, i64 15
  store volatile i8 49, ptr %first, align 1
  store volatile i8 199, ptr %last, align 1
  %first_value = load volatile i8, ptr %first, align 1
  %last_value = load volatile i8, ptr %last, align 1
  %checksum = add i8 %first_value, %last_value
  %result = zext i8 %checksum to i64
  %stack_pointer = call ptr asm sideeffect inteldialect "mov $0, rsp", "=r,~{memory}"()
  %bytes_address = ptrtoint ptr %bytes to i64
  %stack_address = ptrtoint ptr %stack_pointer to i64
  store volatile i64 %bytes_address, ptr @redzone_bytes_address, align 8
  store volatile i64 %stack_address, ptr @redzone_bytes_stack_pointer, align 8
  ret i64 %result
}
"#;
    let ir = EmittedLlvmModule::without_snapshot_requirements(ir);
    let harness = root.join("redzone_stack.c");
    std::fs::write(
        &harness,
        r#"
#define _GNU_SOURCE
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <ucontext.h>
#include <unistd.h>

extern uint64_t redzone_bytes(void);
uint64_t redzone_bytes_address;
uint64_t redzone_bytes_stack_pointer;
static volatile uint64_t checksum;
static ucontext_t original;

static void run_probe(void) {
    checksum = redzone_bytes();
}

int main(void) {
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) return 1;
    size_t page = (size_t)page_size;
    void *mapping = mmap(NULL, page * 3, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mapping == MAP_FAILED) return 2;
    uintptr_t stack_low = (uintptr_t)mapping + page;
    uintptr_t stack_top = stack_low + page;
    if (mprotect((void *)stack_low, page, PROT_READ | PROT_WRITE) != 0) return 3;

    ucontext_t alternate;
    if (getcontext(&alternate) != 0) return 4;
    alternate.uc_stack.ss_sp = (void *)stack_low;
    alternate.uc_stack.ss_size = page;
    alternate.uc_link = &original;
    makecontext(&alternate, run_probe, 0);
    if (swapcontext(&original, &alternate) != 0) return 5;

    uintptr_t bytes = (uintptr_t)redzone_bytes_address;
    uintptr_t stack_pointer = (uintptr_t)redzone_bytes_stack_pointer;
    if (checksum != 248) return 6;
    if (bytes < stack_low || bytes + 16 > stack_top) return 7;
    if (stack_pointer < stack_low || stack_pointer >= stack_top) return 8;
    if ((bytes < stack_pointer) != EXPECT_REDZONE) return 9;
    return 0;
}
"#,
    )
    .unwrap();

    let toolchain = required_toolchain();
    let clang = jai_test_support::require_llvm_tool("clang");
    for (disable_redzone, expect_redzone) in [(false, 1), (true, 0)] {
        let object = root.join(if disable_redzone {
            "redzone-disabled.o"
        } else {
            "redzone-enabled.o"
        });
        toolchain
            .compile_ir_to_object_with_options(
                &ir,
                &object,
                &jai_semantic_model::FrozenTarget::default(),
                &LlvmCodegenOptions {
                    passes: crate::PassOptions {
                        disable_redzone,
                        ..Default::default()
                    },
                    ..LlvmCodegenOptions::default()
                },
            )
            .unwrap();
        let executable = root.join(if disable_redzone {
            "redzone-disabled"
        } else {
            "redzone-enabled"
        });
        let output = Command::new(&clang)
            .arg(format!("-DEXPECT_REDZONE={expect_redzone}"))
            .arg(&harness)
            .arg(&object)
            .arg("-o")
            .arg(&executable)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "clang failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let output = Command::new(&executable).output().unwrap();
        assert!(
            output.status.success(),
            "{} failed with {:?}: stdout={} stderr={}",
            executable.display(),
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn compiler_object_links_and_runs_with_raw_startup() {
    jai_test_support::require_llvm_tools(&["clang", "ld.lld"]);
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let constant = constants.intern(ConstantValue::Integer(0.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(8), signature);
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s32, constant, None).unwrap();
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
    .object_fixture(&[("jai_main", &function)], &LlvmCodegenOptions::default())
    .unwrap();
    let root = jai_test_support::TestRoot::new("compiler-object-links-and-runs");
    let compiler_object = root.join("compiler-main.o");
    let startup_source = root.join("compiler-start.s");
    let startup_object = root.join("compiler-start.o");
    let executable = root.join("compiler-executable");
    std::fs::write(&compiler_object, &ir.object).unwrap();
    std::fs::write(&startup_source, ".text\n.globl _start\n_start:\n  sub $16, %rsp\n  movl $-991, (%rsp)\n  mov %rsp, %rdi\n  call jai_main\n  mov (%rsp), %edi\n  mov $60, %eax\n  syscall\n").unwrap();
    assert!(
        std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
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
    plan.objects = vec![compiler_object.clone()];
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    super::check_linux_x64_executable(&executable, 0);
}

#[test]
fn native_context_tls_and_process_policy_follow_the_physical_target() {
    use jai_semantic_model::{FrozenTarget, Target, TargetDelivery};

    for physical in [
        Target::WindowsX64,
        Target::WindowsArm64,
        Target::MacosX64,
        Target::MacosArm64,
    ] {
        let target = FrozenTarget::of(physical);
        let library = NativeHostedStartup::context_runtime_only()
            .emit_llvm_ir(&target)
            .unwrap();
        assert!(
            library.contains("@jai_current_context = weak thread_local global ptr null"),
            "{library}"
        );
        assert!(
            library.contains("@jai_context_depth = weak thread_local global i64 0"),
            "{library}"
        );
        assert!(!library.contains("@signal"), "{library}");
        let startup = NativeHostedStartup::for_external_main();
        let ir = startup.emit_llvm_ir(&target).unwrap();
        let macos = physical.os() == jai_semantic_model::TargetOs::Macos;
        assert_eq!(ir.contains("@signal"), macos, "{ir}");
        assert_eq!(
            ir.contains("__DATA,__mod_init_func,mod_init_funcs"),
            macos,
            "{ir}"
        );
        let bytes = startup
            .compile_object(&required_toolchain(), &target, &Default::default())
            .unwrap();
        let file = object::File::parse(bytes.as_slice()).unwrap();
        assert_eq!(file.section_by_name("__mod_init_func").is_some(), macos);
        if macos {
            assert!(file.section_by_name("__thread_vars").is_some());
        } else {
            assert!(
                file.sections()
                    .any(|section| section.name().is_ok_and(|name| name.starts_with(".tls")))
            );
        }
    }
    let standalone = FrozenTarget::resolve(
        Target::LinuxX64,
        Some("x86_64-unknown-windows"),
        TargetDelivery::CustomObject,
    )
    .unwrap();
    assert!(
        NativeHostedStartup::context_storage_only()
            .emit_llvm_ir(&standalone)
            .is_err()
    );
}

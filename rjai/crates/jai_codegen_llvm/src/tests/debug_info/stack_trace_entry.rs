#[cfg(target_os = "linux")]
use super::*;

#[test]
#[cfg(target_os = "linux")]
fn branch_free_trace_entry_finishes_before_named_breakpoints_at_o0_and_o2() {
    jai_base::run_on_compiler_stack(|| {
        let root = jai_test_support::TestRoot::new("branch-free-trace-debug");
        let source_path = root.join("trace-entry.jai");
        let source = b"ready: u32 = 91;\nprobe :: (parameter: s32) -> s32 {\n    ready = no_inline observe_depth(context.stack_trace);\n    return parameter;\n}\nobserve_depth :: (frame: *Stack_Trace_Node) -> u32 #no_context { return frame.call_depth; }\n";
        std::fs::write(&source_path, source).unwrap();
        let program = DebugProgram::standalone(source, "probe", true);
        let symbol = program.symbol("probe");
        let mut function = program.function("probe").clone();
        fixture::spill_before_trace(&mut function);
        let data_image = program.data();
        let debug_globals = program.debug_globals(&["ready"]);
        assert_eq!(function.blocks.len(), 1, "trace setup introduces no blocks");
        let signature = function.signatures[&function.signature].clone();
        let integer = signature.parameters[0];
        let mut wrapper = FunctionBuilder::new(SignatureId(9903), ExecutableSignature {
            parameters: vec![integer],
            returns: vec![integer],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let entry = wrapper.create_block();
        let argument = wrapper
            .add_block_parameter(entry, integer, jai_jir::ValueClass::Runtime)
            .unwrap();
        let context = wrapper
            .append_context_create(entry, signature.context_type.unwrap(), None)
            .unwrap();
        wrapper.set_context_value(Some(context));
        wrapper.register_signature(function.signature, signature);
        let result = wrapper
            .append_call(
                entry,
                Callee::Direct {
                    symbol: symbol.clone(),
                    signature: function.signature,
                },
                vec![argument],
                None,
                jai_base::Inlining::Never,
            )
            .unwrap();
        wrapper
            .set_terminator(entry, Terminator::Return { values: result }, None)
            .unwrap();
        let wrapper = wrapper.finish().unwrap();
        let stores = program.image();
        let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        )
        .with_debug_info(true)
        .with_loaded_llvm_debug_producer()
        .unwrap()
        .with_debug_documents([program.document(&source_path)])
        .unwrap()
        .with_data_image(data_image)
        .with_debug_globals(debug_globals);
        let depth_symbol = program.symbol("observe_depth");
        let functions: &[(&str, &Function)] = &[
            (&depth_symbol, program.function("observe_depth")),
            (&symbol, &function),
            ("invoke", &wrapper),
        ];
        for optimization_level in [0u8, 2] {
            let ir = emitter
                .object_fixture(functions, &LlvmCodegenOptions {
                    optimization_level: optimization_level.try_into().unwrap(),
                    ..Default::default()
                })
                .unwrap();
            let body = ir
                .split(&format!("define void @{symbol}("))
                .nth(1)
                .expect("probe LLVM function")
                .split("\n}")
                .next()
                .unwrap();
            assert!(body.contains("select i1"), "{body}");
            assert!(!body.contains("br i1"), "{body}");
            println!("Production IR:\n{ir}");
            let c_source = root.join("caller.c");
            std::fs::write(
                &c_source,
                "extern int invoke(int);\nint main(void) { return invoke(73) != 73; }\n",
            )
            .unwrap();
            let object = root.join(format!("probe-o{optimization_level}.o"));
            std::fs::write(&object, &ir.object).unwrap();
            let executable = root.join(format!("probe-o{optimization_level}"));
            let output = Command::new(jai_test_support::require_llvm_tool("clang"))
                .arg("-g")
                .arg("-no-pie")
                .arg(&c_source)
                .arg(&object)
                .arg("-o")
                .arg(&executable)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "link: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(Command::new(&executable).status().unwrap().success());
            let lines = Command::new(jai_test_support::require_llvm_tool("llvm-dwarfdump"))
                .arg("--debug-line")
                .arg(&object)
                .output()
                .unwrap();
            assert!(lines.status.success());
            let lines = String::from_utf8_lossy(&lines.stdout);
            println!("O{optimization_level} line table:\n{lines}");
            let prologue = lines
                .lines()
                .rev()
                .find(|line| line.starts_with("0x") && line.contains("prologue_end"))
                .expect("prologue_end");
            assert_eq!(prologue.split_whitespace().nth(1), Some("3"), "{prologue}");
            let assembly = Command::new(
                jai_test_support::resolve_external_tool("llvm-objdump")
                    .expect("llvm-objdump is required"),
            )
            .args(["-d", &format!("--disassemble-symbols={symbol}")])
            .arg(&object)
            .output()
            .unwrap();
            assert!(assembly.status.success());
            let assembly = String::from_utf8_lossy(&assembly.stdout);
            println!("O{optimization_level} machine code:\n{assembly}");
            assert!(
                !assembly
                    .lines()
                    .any(|line| line.contains("\tj") && !line.contains("\tjmp")),
                "conditional branch in straight-line trace probe:\n{assembly}"
            );
            for (debugger, args) in [
                ("gdb", vec![
                    "--batch",
                    "--nx",
                    "--quiet",
                    "-ex",
                    "set disable-randomization off",
                    "-ex",
                    "break probe",
                    "-ex",
                    "run",
                    "-ex",
                    "info args",
                    "-ex",
                    "bt",
                    "-ex",
                    "next",
                    "-ex",
                    "frame",
                    "-ex",
                    "print ready",
                ]),
                ("lldb", vec![
                    "--batch",
                    "--no-lldbinit",
                    "-o",
                    "settings set target.disable-aslr false",
                    "-o",
                    "breakpoint set --name probe",
                    "-o",
                    "run",
                    "-o",
                    "frame variable parameter",
                    "-o",
                    "thread backtrace",
                    "-o",
                    "next",
                    "-o",
                    "frame info",
                    "-o",
                    "expression -- ready",
                ]),
            ] {
                let output =
                    Command::new(jai_test_support::resolve_external_tool(debugger).unwrap())
                        .args(args)
                        .arg(&executable)
                        .output()
                        .unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                let stderr = String::from_utf8_lossy(&output.stderr);
                println!("O{optimization_level} {debugger}:\n{stdout}\n{stderr}");
                assert!(output.status.success(), "{debugger}: {stdout}\n{stderr}");
                assert!(stdout.contains("parameter = 73"), "{stdout}");
                assert!(stdout.contains("trace-entry.jai:3"), "{stdout}");
                assert!(stdout.contains("trace-entry.jai:4"), "{stdout}");
                assert!(
                    stdout.contains("invoke") && stdout.contains("main"),
                    "{stdout}"
                );
                let ready = if debugger == "gdb" {
                    "$1 = 1"
                } else {
                    "$0 = 1"
                };
                assert!(
                    stdout.contains(ready),
                    "first statement did not observe initialized trace depth:\n{stdout}"
                );
            }
        }
    });
}

use super::*;

#[test]
fn wasm64_multiplication_helpers_link_and_match_big_integer_oracle() {
    let target = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let module =
        EmittedLlvmModule::without_snapshot_requirements(include_str!("wasm_arithmetic.ll"));
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
    let root = jai_test_support::TestRoot::new("wasm64-multiplication");
    let runner = root.join("oracle.mjs");
    std::fs::write(&runner, include_str!("wasm_arithmetic.mjs")).unwrap();
    for optimization_level in [0u8, 2] {
        let options = LlvmCodegenOptions {
            optimization_level: optimization_level.try_into().unwrap(),
            ..LlvmCodegenOptions::default()
        };
        let (bytes, _) = required_toolchain()
            .compile_ir_to_bytes_with_options(
                &module,
                &target,
                &options,
                LlvmOutputFormat::Object,
                &[],
            )
            .unwrap();
        let object = root.join(format!("multiply-o{optimization_level}.o"));
        std::fs::write(&object, bytes).unwrap();
        // Real codegen partitions each carry the same weak helper definition.
        let (helper_bytes, _) = required_toolchain()
            .compile_one_module(
                &emitter,
                crate::ir_module::ModuleFunctions::Standalone(&[]),
                &options,
                NativeModuleOutput {
                    format: LlvmOutputFormat::Object,
                    dumps: &[],
                    native_support: None,
                },
            )
            .unwrap();
        let helper = root.join(format!("helper-o{optimization_level}.o"));
        std::fs::write(&helper, helper_bytes).unwrap();
        let output = root.join(format!("multiply-o{optimization_level}.wasm"));
        let mut plan =
            jai_link::LinkPlan::new(jai_link::OutputKind::SharedLibrary, &output, target.clone())
                .with_exports([
                    "signed_value",
                    "signed_overflow",
                    "unsigned_value",
                    "unsigned_overflow",
                    "wide_multiply",
                    "wide_shift_left",
                    "wide_shift_right",
                    "wide_shift_signed",
                ]);
        plan.objects.extend([object, helper]);
        required_linker().link(&plan).unwrap();
        let node = std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into());
        let execution = Command::new(&node)
            .arg(&runner)
            .arg(&output)
            .output()
            .unwrap_or_else(|error| panic!("run {node:?} (JAI_WASM_NODE): {error}"));
        assert!(
            execution.status.success(),
            "O{optimization_level} Node oracle: {}",
            String::from_utf8_lossy(&execution.stderr)
        );
        let wasmtime = std::env::var_os("JAI_WASMTIME").unwrap_or_else(|| "wasmtime".into());
        let validation = Command::new(&wasmtime)
            .args(["compile", "--wasm", "memory64", "-o"])
            .arg(root.join(format!("multiply-o{optimization_level}.cwasm")))
            .arg(&output)
            .output()
            .unwrap_or_else(|error| panic!("run {wasmtime:?} (JAI_WASMTIME): {error}"));
        assert!(
            validation.status.success(),
            "O{optimization_level} Wasmtime validation: {}",
            String::from_utf8_lossy(&validation.stderr)
        );
    }
}

use std::ffi::OsString;

use super::*;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
const WASM_TOOL_TIMEOUT: u64 = 30;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
// `timeout` owns a process group, so a timed-out tool cannot leave descendants
// running after its direct child exits.
fn run_bounded_tool(
    tool: &std::path::Path,
    arguments: &[OsString],
    environment: &[(OsString, OsString)],
    phase: &str,
    seconds: u64,
) -> Result<std::process::Output, String> {
    let timeout = jai_test_support::resolve_external_tool("timeout")
        .map_err(|error| format!("{phase}: resolve bounded process owner: {error}"))?;
    let mut command = Command::new(timeout);
    command
        .args(["--signal=TERM", "--kill-after=2s"])
        .arg(format!("{seconds}s"))
        .arg(tool)
        .args(arguments)
        .envs(environment.iter().cloned());
    let output = command
        .output()
        .map_err(|error| format!("{phase}: launch {}: {error}", tool.display()))?;
    if !output.status.success() {
        let deadline = if output.status.code() == Some(124) {
            format!(" returned timeout status 124 (deadline {seconds}s)")
        } else {
            String::new()
        };
        return Err(format!(
            "{phase}:{deadline}: {} exited with {}; stdout:\n{}\nstderr:\n{}",
            tool.display(),
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        ));
    }
    Ok(output)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn compile_wasm64_c_object(
    source: &std::path::Path,
    object: &std::path::Path,
    environment: &[(OsString, OsString)],
) -> Result<(), String> {
    let clang = jai_test_support::resolve_llvm_tool("clang")
        .map_err(|error| format!("Clang selection: {error}"))?;
    let resource_dir_output = run_bounded_tool(
        &clang,
        &[OsString::from("-print-resource-dir")],
        environment,
        "Clang resource-directory query",
        WASM_TOOL_TIMEOUT,
    )?;
    let resource_dir = std::path::PathBuf::from(
        String::from_utf8_lossy(&resource_dir_output.stdout)
            .trim()
            .to_owned(),
    );
    if !resource_dir.is_dir() {
        return Err(format!(
            "Clang resource-directory query returned a missing directory: {}",
            resource_dir.display()
        ));
    }
    let builtin_headers = resource_dir.join("include");
    if !builtin_headers.join("stdarg.h").is_file() {
        return Err(format!(
            "Clang resource headers are missing stdarg.h: {}",
            builtin_headers.display()
        ));
    }

    // `-cc1` avoids injecting the selected wrapper's host target and hardening
    // flags; use the resource headers queried from that same selected Clang.
    let arguments = [
        "-cc1".into(),
        "-triple".into(),
        "wasm64-unknown-unknown".into(),
        "-target-cpu".into(),
        "generic".into(),
        "-mrelocation-model".into(),
        "static".into(),
        "-fvisibility=hidden".into(),
        "-ffreestanding".into(),
        "-O0".into(),
        "-internal-isystem".into(),
        builtin_headers.into_os_string(),
        "-x".into(),
        "c".into(),
        source.as_os_str().to_owned(),
        "-emit-obj".into(),
        "-o".into(),
        object.as_os_str().to_owned(),
    ];
    run_bounded_tool(
        &clang,
        &arguments,
        environment,
        "Clang wasm64 C object compilation",
        WASM_TOOL_TIMEOUT,
    )?;
    let metadata = std::fs::metadata(object).map_err(|error| {
        format!(
            "Clang wasm64 C object compilation produced no object at {}: {error}",
            object.display()
        )
    })?;
    if !metadata.is_file() || metadata.len() == 0 {
        return Err(format!(
            "Clang wasm64 C object compilation produced an empty object at {}",
            object.display()
        ));
    }
    Ok(())
}

pub(super) fn wasm64_shared_module(
    root: &std::path::Path,
    target: jai_semantic_model::FrozenTarget,
    objects: &[&std::path::Path],
    exports: &[&str],
    label: &str,
) -> std::path::PathBuf {
    let output = root.join(format!("{label}.wasm"));
    let mut plan = jai_link::LinkPlan::new(jai_link::OutputKind::SharedLibrary, &output, target)
        .with_exports(exports.iter().copied());
    plan.objects
        .extend(objects.iter().map(|path| path.to_path_buf()));
    required_linker().link(&plan).unwrap();
    assert!(
        output.is_file(),
        "wasm-ld did not create {}",
        output.display()
    );
    output
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn validate_wasm64_module(
    wasm: &std::path::Path,
    validated: &std::path::Path,
) -> Result<(), String> {
    let wasmtime = jai_test_support::resolve_external_tool("wasmtime")
        .map_err(|error| format!("Wasmtime selection: {error}"))?;
    let arguments = [
        "compile".into(),
        "-W".into(),
        "memory64=y".into(),
        wasm.as_os_str().to_owned(),
        "-o".into(),
        validated.as_os_str().to_owned(),
    ];
    run_bounded_tool(
        &wasmtime,
        &arguments,
        &[],
        "Wasmtime memory64 validation",
        WASM_TOOL_TIMEOUT,
    )
    .map(|_| ())
}

pub(super) fn run_node_wasm64(
    wasm: &std::path::Path,
    script: &str,
    phase: &str,
) -> Result<std::process::Output, String> {
    run_node(
        &["-e".into(), script.into(), wasm.as_os_str().to_owned()],
        phase,
        30,
    )
}

pub(super) fn run_node(
    arguments: &[OsString],
    phase: &str,
    seconds: u64,
) -> Result<std::process::Output, String> {
    let node = match std::env::var_os("JAI_WASM_NODE") {
        Some(selected) => {
            jai_test_support::resolve_external_tool(std::path::PathBuf::from(selected))
                .map_err(|error| format!("Node selection from JAI_WASM_NODE: {error}"))?
        },
        None => jai_test_support::resolve_external_tool("node")
            .map_err(|error| format!("Node selection: {error}"))?,
    };
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        run_bounded_tool(&node, arguments, &[], phase, seconds)
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        // These Node oracles do not start subprocesses. Capture to files so a
        // full pipe cannot block the child while the parent watches its deadline.
        let root = jai_test_support::TestRoot::new("wasm-node");
        let stdout = root.join("stdout");
        let stderr = root.join("stderr");
        let run = || -> std::io::Result<std::process::Output> {
            let mut child = Command::new(&node)
                .args(arguments)
                .stdin(Stdio::null())
                .stdout(std::fs::File::create(&stdout)?)
                .stderr(std::fs::File::create(&stderr)?)
                .spawn()?;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(seconds);
            let status = loop {
                match child.try_wait() {
                    Ok(Some(status)) => break status,
                    Ok(None) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(10))
                    },
                    result => {
                        child.kill()?;
                        child.wait()?;
                        let _status = result?;
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!("deadline {seconds}s"),
                        ));
                    },
                }
            };
            Ok(std::process::Output {
                status,
                stdout: std::fs::read(&stdout)?,
                stderr: std::fs::read(&stderr)?,
            })
        };
        let output = run().map_err(|error| format!("{phase}: {}: {error}", node.display()))?;
        if !output.status.success() {
            return Err(format!(
                "{phase}: {} exited with {}; stdout:\n{}\nstderr:\n{}",
                node.display(),
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Ok(output)
    }
}

/// Check the actual linker-owned memory, not an unused JavaScript import.
/// Return the observed page counts so two emitters can also be compared.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(super) fn observe_memory64_growth(wasm: &std::path::Path, phase: &str) -> String {
    let execution = run_node_wasm64(
        wasm,
        r#"
const fs = require('node:fs');
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
if (WebAssembly.Module.imports(module).some(({kind}) => kind === 'memory')) {
    throw new Error('expected linker-owned memory, not a memory import');
}
const {memory, probe_size, probe_grow} = new WebAssembly.Instance(module, {}).exports;
if (!(memory instanceof WebAssembly.Memory)) throw new Error('missing exported memory');
const pageBytes = 65536;
const initialBytes = memory.buffer.byteLength;
const before = probe_size();
const previous = probe_grow();
const after = probe_size();
const finalBytes = memory.buffer.byteLength;
if (before !== BigInt(initialBytes / pageBytes) || previous !== before ||
    after !== before + 1n || finalBytes !== initialBytes + pageBytes) {
    throw new Error(`pages ${before}/${previous}/${after}; bytes ${initialBytes}/${finalBytes}`);
}
console.log(`${before}/${previous}/${after}`);
"#,
        phase,
    )
    .unwrap_or_else(|error| panic!("Node memory64 execution: {error}"));
    String::from_utf8(execution.stdout)
        .unwrap()
        .trim()
        .to_owned()
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm64_external_void_global_retains_linker_symbol_address() {
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let pointer = types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![pointer],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(37), signature);
    let entry = builder.create_block();
    let heap_base = builder.add_external_place(void, 1, "__heap_base", None);
    let address = builder
        .append_address_of(entry, pointer, heap_base, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![address],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .object_fixture(
            &[("heap_address", &function)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();
    assert!(
        ir.contains("@__heap_base = external global i8, align 1"),
        "{ir}"
    );
    assert!(ir.contains("ptr @__heap_base"), "{ir}");

    let root = jai_test_support::TestRoot::new("wasm64-external-void-global");
    let object = root.join("heap.o");
    std::fs::write(&object, &ir.object).unwrap();
    let output = wasm64_shared_module(&root, target, &[&object], &["heap_address"], "heap");
    validate_wasm64_module(&output, &root.join("heap.cwasm"))
        .unwrap_or_else(|error| panic!("Wasmtime validation: {error}"));
    run_node_wasm64(
        &output,
        r#"
const fs = require("node:fs");
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
const memory = new WebAssembly.Memory({initial: 2n, maximum: 8n, address: "i64"});
const instance = new WebAssembly.Instance(module, {env: {memory}});
if (instance.exports.heap_address() <= 0n) throw new Error("invalid heap base address");
"#,
        "wasm64 linker-provided heap base",
    )
    .unwrap_or_else(|error| panic!("Node heap base execution: {error}"));
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn authored_wasm64_memory_intrinsics_compile_and_execute() {
    jai_base::run_on_compiler_stack(|| {
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
        let source = br#"
memory_size :: (index: s32) -> u64 #no_context #intrinsic "llvm.wasm.memory.size.i64";
memory_grow :: (index: s32, pages: u64) -> u64 #no_context #intrinsic "llvm.wasm.memory.grow.i64";
probe_size :: () -> u64 #c_call #no_context { return memory_size(0); }
probe_grow :: () -> u64 #c_call #no_context { return memory_grow(0, 1); }
probe_dynamic :: (index: s32) -> u64 #c_call #no_context { return memory_size(index); }
"#;
        let program = SourceProgram::build(
            source,
            &["probe_size", "probe_grow", "probe_dynamic"],
            target.physical(),
        );
        let functions =
            ["probe_size", "probe_grow", "probe_dynamic"].map(|name| program.body(name));
        let stores = program.image();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        );
        let bodies = [("probe_size", functions[0]), ("probe_grow", functions[1])];
        let ir = emitter.emit_module(&bodies).expect("emit memory64 module");
        assert!(matches!(
            LlvmModuleEmitter::new_with_aggregates(
                stores.types(),
                stores.constants(),
                stores.aggregates(),
                &target,
            )
            .emit_module(&[("probe_dynamic", functions[2])]),
            Err(CodegenError::UnsupportedInstruction(message))
                if message.contains("memory index must be an integer constant")
        ));
        assert!(
            ir.contains("call i64 @llvm.wasm.memory.size.i64(i32 0)"),
            "{ir}"
        );
        assert!(
            ir.contains("call i64 @llvm.wasm.memory.grow.i64(i32 0, i64 "),
            "{ir}"
        );

        let root = jai_test_support::TestRoot::new("authored-wasm64-memory-intrinsics");
        let object = root.join("memory.o");
        {
            let (bytes, _) =
                super::native::standalone_object(&emitter, &bodies, &LlvmCodegenOptions::default());
            std::fs::write(&object, bytes).unwrap();
        }
        let output = wasm64_shared_module(
            &root,
            target,
            &[&object],
            &["probe_size", "probe_grow"],
            "memory",
        );
        validate_wasm64_module(&output, &root.join("validated.cwasm"))
            .unwrap_or_else(|error| panic!("Wasmtime validation: {error}"));
        observe_memory64_growth(&output, "authored memory64 intrinsic execution");
    });
}

#[test]
fn wasm64_module_includes_multi3_for_backend_lowering() {
    jai_base::run_on_compiler_stack(|| {
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
        let source = b"main :: () {}\n";
        let program = SourceProgram::build(source, &[], target.physical());
        let function = program.body("main");
        let stores = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        )
        .emit_module(&[("main", function)])
        .unwrap();
        assert!(
            ir.contains("define weak hidden void @__multi3("),
            "wasm64 module does not define LLVM's multiplication helper:\n{ir}"
        );
    });
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn authored_wasm64_foreign_color_and_string_abi_compile_and_link() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"
Color :: struct { red, green, blue, alpha: u8; }

color_probe :: (color: Color) -> s32 #foreign;
string_probe :: (text: string) -> s32 #foreign;
bool_probe :: (flag: bool) -> bool #foreign;

wasm_abi_probe :: (color: Color, text: string, flag: bool) -> s32 #c_call #no_context {
    color_result := color_probe(color);
    string_result := string_probe(text);
    bool_result := bool_probe(flag);
    if bool_result return color_result + string_result + 1;
    return color_result + string_result;
}
"#;
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
        let program = SourceProgram::build(source, &["wasm_abi_probe"], target.physical());
        let function = program.body("wasm_abi_probe");
        let stores = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        )
        .object_fixture(
            &[("wasm_abi_probe", function)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();
        assert!(
            ir.contains("declare i32 @color_probe(ptr byval({ i8, i8, i8, i8 }) align 1)"),
            "Color must use the wasm64 C aggregate by-value carrier:\n{ir}"
        );
        assert!(
            ir.contains("declare i32 @string_probe(ptr byval({ i64, ptr }) align 8)"),
            "string must use the wasm64 C descriptor by-value carrier:\n{ir}"
        );
        assert!(
            ir.lines().any(|line| {
                line.contains("define")
                    && line.contains("@wasm_abi_probe(")
                    && line.contains("ptr byval({ i8, i8, i8, i8 }) align 1")
                    && line.contains("ptr byval({ i64, ptr }) align 8")
            }),
            "wasm64 C definition must retain both aggregate byval parameters:\n{ir}"
        );
        assert!(
            ir.contains("declare zeroext i1 @bool_probe(i1 zeroext)"),
            "bool must use the wasm64 C _Bool carrier:\n{ir}"
        );
        assert!(
            ir.contains("call i32 @color_probe(ptr byval({ i8, i8, i8, i8 }) align 1 "),
            "{ir}"
        );
        assert!(
            ir.contains("call i32 @string_probe(ptr byval({ i64, ptr }) align 8 "),
            "{ir}"
        );
        assert!(
            ir.contains("call zeroext i1 @bool_probe(i1 zeroext "),
            "{ir}"
        );
        assert!(ir.contains("br i1 "), "{ir}");
        assert!(
            ir.contains("target triple = \"wasm64-unknown-unknown\""),
            "{ir}"
        );

        let root = jai_test_support::TestRoot::new("authored-wasm64-foreign-abi");
        let object = root.join("authored.o");
        let c_source = root.join("control.c");
        let c_object = root.join("control.o");
        std::fs::write(&object, &ir.object).unwrap();
        std::fs::write(
            &c_source,
            r#"
struct Color { unsigned char red, green, blue, alpha; };
struct String { long long count; unsigned char *data; };
extern int wasm_abi_probe(struct Color, struct String, _Bool);
int color_probe(struct Color color) {
    return color.red + color.green + color.blue + color.alpha;
}
int string_probe(struct String text) {
    static const unsigned char expected[] = "hello";
    if (text.count != 5) return -100;
    for (int index = 0; index < 5; index++) {
        if (text.data[index] != expected[index]) return -101;
    }
    return 15;
}
_Bool bool_probe(_Bool flag) { return !flag; }
int c_driver(_Bool flag) {
    static unsigned char text[] = "hello";
    struct Color color = {1, 2, 3, 4};
    struct String string = {5, text};
    return wasm_abi_probe(color, string, flag);
}
"#,
        )
        .unwrap();
        compile_wasm64_c_object(&c_source, &c_object, &[])
            .unwrap_or_else(|error| panic!("authored ABI C oracle: {error}"));
        let output = wasm64_shared_module(
            &root,
            target,
            &[&object, &c_object],
            &["c_driver"],
            "authored",
        );
        let validated = root.join("validated.cwasm");
        validate_wasm64_module(&output, &validated)
            .unwrap_or_else(|error| panic!("authored ABI Wasmtime validation: {error}"));
        let execution = run_node_wasm64(
            &output,
            r#"
const fs = require("node:fs");
if (Number(process.versions.node.split(".")[0]) < 24) throw new Error("Node 24 or newer is required");
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
if (WebAssembly.Module.imports(module).length !== 0) throw new Error("unexpected host helper import");
const instance = new WebAssembly.Instance(module, {});
const answers = [instance.exports.c_driver(1), instance.exports.c_driver(0)];
if (answers[0] !== 25 || answers[1] !== 26) throw new Error(`authored C ABI wire: ${answers}`);
console.log(answers.join(" "));
"#,
            "authored ABI Node wasm64 execution",
        )
        .unwrap_or_else(|error| panic!("authored ABI Node execution: {error}"));
        assert_eq!(String::from_utf8_lossy(&execution.stdout).trim(), "25 26");
    });
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm64_singleton_results_interoperate_with_independent_c_caller_and_callee() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"
Flag :: struct { value: bool; }
c_flip :: (value: Flag) -> Flag #foreign;
jai_flip :: (value: Flag) -> Flag #c_call #no_context { return c_flip(value); }
signed_value :: () -> s8 #c_call #no_context { return -1; }
read_flag :: (p: *bool) -> bool #c_call #no_context { return p.*; }
Single :: struct { value: u32; }
c_single :: (value: Single) -> Single #foreign;
jai_single :: (value: Single) -> Single #c_call #no_context {
    return c_single(value);
}
"#;
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
        let names = ["jai_single", "jai_flip", "signed_value", "read_flag"];
        let program = SourceProgram::build(source, &names, target.physical());
        let functions = names.map(|name| (name, program.body(name)));
        let stores = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        )
        .object_fixture(&functions, &LlvmCodegenOptions::default())
        .unwrap();
        assert!(ir.contains("declare i1 @c_flip(i1)"), "{ir}");
        assert!(ir.contains("icmp ne i8 "), "{ir}");

        let root = jai_test_support::TestRoot::new("wasm64-singleton-c-wire");
        let jai_object = root.join("jai.o");
        let c_source = root.join("control.c");
        std::fs::write(&jai_object, &ir.object).unwrap();
        std::fs::write(
            &c_source,
            r#"
struct Flag { _Bool value; };
extern struct Flag jai_flip(struct Flag value);
extern _Bool read_flag(unsigned char *p);
struct Flag c_flip(struct Flag value) { value.value = !value.value; return value; }
struct Single { unsigned int value; };
extern struct Single jai_single(struct Single value);
struct Single c_single(struct Single value) {
    value.value = value.value * 3 + 7;
    return value;
}
unsigned int c_driver(unsigned int input) {
    unsigned char raw = 2;
    if (!read_flag(&raw)) return 0;
    struct Flag flag = { input != 11 };
    if (jai_flip(flag).value == flag.value) return 0;
    struct Single value = { input };
    return jai_single(value).value;
}
"#,
        )
        .unwrap();
        let c_object = root.join("control.o");
        compile_wasm64_c_object(&c_source, &c_object, &[])
            .unwrap_or_else(|error| panic!("singleton C oracle: {error}"));
        let output = wasm64_shared_module(
            &root,
            target,
            &[&jai_object, &c_object],
            &["c_driver", "signed_value"],
            "singleton",
        );
        let validated = root.join("validated.cwasm");
        validate_wasm64_module(&output, &validated)
            .unwrap_or_else(|error| panic!("singleton Wasmtime validation: {error}"));
        let execution = run_node_wasm64(
            &output,
            r#"
const fs = require("node:fs");
if (Number(process.versions.node.split(".")[0]) < 24) throw new Error("Node 24 or newer is required");
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
if (WebAssembly.Module.imports(module).length !== 0) throw new Error("unexpected host helper import");
const instance = new WebAssembly.Instance(module, {});
if (instance.exports.signed_value() !== -1) throw new Error("s8 return was not sign-extended");
for (const [input, expected] of [[11, 40], [21, 70]]) {
    const actual = instance.exports.c_driver(input);
    if (actual !== expected) throw new Error(`singleton C wire: ${input} returned ${actual}, wanted ${expected}`);
}
console.log("40 70");
"#,
            "singleton Node wasm64 execution",
        )
        .unwrap_or_else(|error| panic!("singleton Node execution: {error}"));
        assert_eq!(String::from_utf8_lossy(&execution.stdout).trim(), "40 70");
    });
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm64_variadic_calls_pass_one_buffer_after_sret_and_fixed_operands() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let ptr = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut records = Vec::new();
    for (index, (name, fields)) in [("Float", vec![f32_ty]), ("Pair", vec![u64_ty, u64_ty])]
        .into_iter()
        .enumerate()
    {
        let definition = aggregates.declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 9430 + index as u64,
        });
        aggregates.get_mut(definition).unwrap().publish_test_fields(
            fields
                .into_iter()
                .enumerate()
                .map(|(index, ty)| {
                    (
                        format!("field{index}"),
                        jai_semantic_model::test_fixtures::default_field(ty),
                        Vec::new(),
                    )
                })
                .collect(),
        );
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut aggregates,
            definition,
        );
        records.push(types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        }));
    }
    let [single, pair] = records.as_slice() else {
        unreachable!()
    };
    let consumer = ExecutableSignature {
        parameters: vec![s32],
        returns: vec![*pair],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    };
    let wrapper = ExecutableSignature {
        parameters: vec![s32, s32, f64_ty, *single, *pair, s32],
        variadic: false,
        ..consumer.clone()
    };
    let mut functions = Vec::new();
    for (index, indirect) in [false, true].into_iter().enumerate() {
        let consumer_id = jai_jir::SignatureId(9430);
        let mut builder =
            FunctionBuilder::new(jai_jir::SignatureId(9431 + index as u32), wrapper.clone());
        builder.register_signature(consumer_id, consumer.clone());
        let entry = builder.create_block();
        let arguments = wrapper
            .parameters
            .iter()
            .map(|&ty| {
                builder
                    .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                    .unwrap()
            })
            .collect();
        let callee = if indirect {
            let value = builder
                .append_function_ref(entry, ptr, "consume", consumer_id, None, None)
                .unwrap();
            Callee::Indirect {
                value,
                signature: consumer_id,
            }
        } else {
            Callee::Direct {
                symbol: "consume".into(),
                signature: consumer_id,
            }
        };
        let values = builder
            .append_call(
                entry,
                callee,
                arguments,
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values }, None)
            .unwrap();
        functions.push(builder.finish().unwrap());
    }
    let empty_signature = ExecutableSignature {
        parameters: vec![s32],
        returns: vec![s32],
        ..consumer
    };
    let mut definition = FunctionBuilder::new(jai_jir::SignatureId(9433), empty_signature.clone());
    let entry = definition.create_block();
    let tag = definition
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    definition
        .set_terminator(entry, Terminator::Return { values: vec![tag] }, None)
        .unwrap();
    let definition = definition.finish().unwrap();
    let mut empty = FunctionBuilder::new(jai_jir::SignatureId(9434), ExecutableSignature {
        variadic: false,
        ..empty_signature.clone()
    });
    empty.register_signature(jai_jir::SignatureId(9435), empty_signature);
    let entry = empty.create_block();
    let tag = empty
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    let values = empty
        .append_call(
            entry,
            Callee::Direct {
                symbol: "empty_consume".into(),
                signature: jai_jir::SignatureId(9435),
            },
            vec![tag],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    empty
        .set_terminator(entry, Terminator::Return { values }, None)
        .unwrap();
    let empty = empty.finish().unwrap();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let bodies = [
        ("direct", &functions[0]),
        ("indirect", &functions[1]),
        ("variadic_definition", &definition),
        ("empty", &empty),
    ];
    let ir = emitter.emit_module(&bodies).unwrap();
    assert!(
        ir.contains("ptr byval({ i64, i64 }) align 8"),
        "fixed Pair parameter lost its planned byval copy:\n{ir}"
    );
    assert!(
        ir.contains("declare void @consume(ptr sret({ i64, i64 }) align 8, i32, ptr)"),
        "variadic buffer did not follow hidden sret and the fixed parameter:\n{ir}"
    );
    assert!(ir.contains("declare i32 @empty_consume(i32, ptr)"), "{ir}");
    assert!(ir.contains("ptr null)"), "{ir}");
    assert!(!ir.contains("..."), "{ir}");

    let root = jai_test_support::TestRoot::new("wasm64-variadic-codegen-wire");
    let object = root.join("jai.o");
    let source = root.join("control.c");
    let c_object = root.join("control.o");
    {
        let (bytes, _) =
            super::native::standalone_object(&emitter, &bodies, &LlvmCodegenOptions::default());
        std::fs::write(&object, bytes).unwrap();
    }
    std::fs::write(
        &source,
        r#"
#include <stdarg.h>
struct Float { float value; };
struct Pair { unsigned long a, b; };
extern struct Pair direct(int, int, double, struct Float, struct Pair, int);
extern struct Pair indirect(int, int, double, struct Float, struct Pair, int);
extern int empty(int);
extern int variadic_definition(int, ...);
struct Pair consume(int tag, ...) {
    va_list args;
    va_start(args, tag);
    int first = va_arg(args, int);
    double d = va_arg(args, double);
    struct Float f = va_arg(args, struct Float);
    struct Pair p = va_arg(args, struct Pair);
    int last = va_arg(args, int);
    va_end(args);
    struct Pair result = { tag + first + (long)(d * 10) + (long)(f.value * 10) + p.a + p.b + last, p.b + 101 };
    return result;
}
int empty_consume(int tag, ...) { return tag + 13; }
unsigned long c_driver(int which, int tag) {
    struct Float f = { 3.75f };
    struct Pair p = { 41, 53 };
    struct Pair result = which ? indirect(tag, -11, 2.5, f, p, 61) : direct(tag, -11, 2.5, f, p, 61);
    return result.a + result.b;
}
int empty_driver(int tag) { return empty(tag) + variadic_definition(tag, 17, 23.5); }
"#,
    )
    .unwrap();
    compile_wasm64_c_object(&source, &c_object, &[])
        .unwrap_or_else(|error| panic!("variadic C oracle: {error}"));
    let output = wasm64_shared_module(
        &root,
        target,
        &[&object, &c_object],
        &["c_driver", "empty_driver"],
        "control",
    );
    // Node validates the linked memory64 module before the independent C ABI oracle runs.
    let execution = run_node_wasm64(
        &output,
        r#"
const fs = require("node:fs");
if (Number(process.versions.node.split(".")[0]) < 24) throw new Error("Node 24 or newer is required");
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
if (WebAssembly.Module.imports(module).length !== 0) throw new Error("unexpected host helper import");
const instance = new WebAssembly.Instance(module, {});
for (const which of [0, 1]) {
    for (const [tag, expected] of [[7, 367n], [19, 379n]]) {
        const actual = instance.exports.c_driver(which, tag);
        if (actual !== expected) throw new Error(`variadic ${which}, ${tag}: ${actual} != ${expected}`);
    }
}
if (instance.exports.empty_driver(29) !== 71) throw new Error("empty tail or variadic definition");
console.log("367 379 71");
"#,
        "variadic Node wasm64 execution",
    )
    .unwrap_or_else(|error| panic!("variadic Node execution: {error}"));
    assert_eq!(
        String::from_utf8_lossy(&execution.stdout).trim(),
        "367 379 71"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn write_executable(path: &std::path::Path, source: &str) {
    use std::os::unix::fs::PermissionsExt;

    std::fs::write(path, source).unwrap();
    let mut permissions = std::fs::metadata(path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(path, permissions).unwrap();
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn selected_wasm_clang_refusals_keep_their_failure_phase_and_override() {
    if let Some(mode) = std::env::var_os("WASM_C_ORACLE_CHILD_MODE") {
        let mode = mode.to_string_lossy();
        let root = jai_test_support::TestRoot::new("wasm-c-tool-refusal-child");
        let source = root.join("control.c");
        let object = root.join("control.o");
        std::fs::write(&source, "int control(void) { return 7; }\n").unwrap();
        let error = compile_wasm64_c_object(&source, &object, &[])
            .expect_err("the selected compiler refusal control must fail");
        let (phase, evidence) = match mode.as_ref() {
            "missing-override" => ("Clang selection", "JAI_CLANG"),
            "resource-query-failure" => (
                "Clang resource-directory query",
                "resource query fixture refusal",
            ),
            "resource-headers-missing" => ("Clang resource headers", "stdarg.h"),
            "object-compilation-failure" => (
                "Clang wasm64 C object compilation",
                "C compile fixture refusal",
            ),
            _ => panic!("unknown wasm C oracle child mode: {mode}"),
        };
        assert!(error.contains(phase), "wrong failure phase: {error}");
        assert!(
            error.contains(evidence),
            "missing failure evidence: {error}"
        );
        println!("WASM_C_ORACLE_EXPECTED_REFUSAL|{mode}");
        return;
    }

    let root = jai_test_support::TestRoot::new("wasm-c-tool-refusal-controls");
    let empty_resources = root.join("empty-resources");
    std::fs::create_dir(&empty_resources).unwrap();
    let resources_with_headers = root.join("resource-headers");
    let builtin_headers = resources_with_headers.join("include");
    std::fs::create_dir_all(&builtin_headers).unwrap();
    std::fs::write(builtin_headers.join("stdarg.h"), b"").unwrap();
    let query_failure = root.join("clang-query-failure");
    write_executable(
        &query_failure,
        "#!/bin/sh\nprintf '%s\\n' 'resource query fixture refusal' >&2\nexit 27\n",
    );
    let missing_headers = root.join("clang-missing-resource-headers");
    write_executable(
        &missing_headers,
        "#!/bin/sh\nprintf '%s\\n' \"$WASM_C_ORACLE_RESOURCE_DIR\"\n",
    );
    let compile_failure = root.join("clang-compile-failure");
    write_executable(
        &compile_failure,
        "#!/bin/sh\nif [ \"$1\" = '-print-resource-dir' ]; then\n    printf '%s\\n' \"$WASM_C_ORACLE_RESOURCE_DIR\"\n    exit 0\nfi\nprintf '%s\\n' 'C compile fixture refusal' >&2\nexit 29\n",
    );

    let current_exe = std::env::current_exe().unwrap();
    let child_path = jai_test_support::child_test_path!(
        selected_wasm_clang_refusals_keep_their_failure_phase_and_override
    );
    let run_child = |mode: &str, clang: &std::path::Path, resources: Option<&std::path::Path>| {
        let mut environment = vec![
            (
                OsString::from("WASM_C_ORACLE_CHILD_MODE"),
                OsString::from(mode),
            ),
            (OsString::from("JAI_CLANG"), clang.as_os_str().to_owned()),
        ];
        if let Some(resources) = resources {
            environment.push((
                OsString::from("WASM_C_ORACLE_RESOURCE_DIR"),
                resources.as_os_str().to_owned(),
            ));
        }
        let output = run_bounded_tool(
            &current_exe,
            &[
                "--exact".into(),
                child_path.clone().into(),
                "--nocapture".into(),
            ],
            &environment,
            &format!("wasm C refusal control {mode}"),
            WASM_TOOL_TIMEOUT,
        )
        .unwrap_or_else(|error| panic!("run refusal control {mode}: {error}"));
        assert!(
            String::from_utf8_lossy(&output.stdout)
                .contains(&format!("WASM_C_ORACLE_EXPECTED_REFUSAL|{mode}")),
            "child did not exercise {mode}:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    };

    // PATH still contains a valid Clang; the configured invalid override must
    // remain the selected tool and fail without falling back.
    run_child("missing-override", &root.join("missing-clang"), None);
    run_child("resource-query-failure", &query_failure, None);
    run_child(
        "resource-headers-missing",
        &missing_headers,
        Some(&empty_resources),
    );
    run_child(
        "object-compilation-failure",
        &compile_failure,
        Some(&resources_with_headers),
    );
}

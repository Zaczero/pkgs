use super::*;

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm_hosted_startup_stores_arguments_once_and_restores_context() {
    let target = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let startup = WasmHostedStartup::new().with_shared_memory_context();
    let fixture_ir = r#"
declare i32 @__jai_wasm_memcmp(ptr, ptr, i64)
@probe_argv = global [1 x ptr] [ptr null], align 8
@jai_current_context = external thread_local(initialexec) global ptr
@context_outer = global i8 0, align 1
@context_inner = global i8 0, align 1
@context_worker_one = global i8 0, align 1
@context_worker_two = global i8 0, align 1
@memcmp_left = private constant [2 x i8] c"\FF\00", align 1
@memcmp_right = private constant [2 x i8] c"\01\00", align 1

declare void @jai_runtime_wasm_init(i32, ptr)
declare i32 @jai_runtime_hosted_argc()
declare ptr @jai_runtime_hosted_argv()
declare void @jai_runtime_push_context(ptr)
declare void @jai_runtime_pop_context()
declare ptr @jai_runtime_current_context()
declare void @wasm_context_checkpoint(i32, i32, ptr) "wasm-import-module"="env" "wasm-import-name"="wasm_context_checkpoint"

define i64 @probe_start() {
entry:
  call void @jai_runtime_wasm_init(i32 3, ptr @probe_argv)
  %argc = call i32 @jai_runtime_hosted_argc()
  %argv = call ptr @jai_runtime_hosted_argv()
  %arguments_ok = icmp eq ptr %argv, @probe_argv
  %argc_correct = icmp eq i32 %argc, 3
  call void @jai_runtime_wasm_init(i32 7, ptr null)
  %argc_after = call i32 @jai_runtime_hosted_argc()
  %arguments_unchanged = icmp eq i32 %argc_after, 3
  call void @jai_runtime_push_context(ptr @context_outer)
  call void @jai_runtime_push_context(ptr @context_inner)
  call void @jai_runtime_pop_context()
  %current_outer = call ptr @jai_runtime_current_context()
  %outer_restored = icmp eq ptr %current_outer, @context_outer
  call void @jai_runtime_pop_context()
  %current_empty = call ptr @jai_runtime_current_context()
  %context_cleared = icmp eq ptr %current_empty, null
  %left = getelementptr [2 x i8], ptr @memcmp_left, i64 0, i64 0
  %right = getelementptr [2 x i8], ptr @memcmp_right, i64 0, i64 0
  %comparison = call i32 @__jai_wasm_memcmp(ptr %left, ptr %right, i64 2)
  %unsigned_order = icmp sgt i32 %comparison, 0
  %checks0 = and i1 %arguments_ok, %argc_correct
  %checks1 = and i1 %arguments_unchanged, %outer_restored
  %checks2 = and i1 %context_cleared, %unsigned_order
  %checks3 = and i1 %checks0, %checks1
  %checks = and i1 %checks2, %checks3
  %result = select i1 %checks, i64 42, i64 0
  ret i64 %result
}

define i64 @context_one_address() {
entry:
  %address = ptrtoint ptr @context_worker_one to i64
  ret i64 %address
}

define i64 @context_two_address() {
entry:
  %address = ptrtoint ptr @context_worker_two to i64
  ret i64 %address
}

define i64 @probe_worker(i32 %worker_id) {
entry:
  call void @jai_runtime_wasm_init(i32 7, ptr null)
  %argc = call i32 @jai_runtime_hosted_argc()
  %argv = call ptr @jai_runtime_hosted_argv()
  %argc_correct = icmp eq i32 %argc, 3
  %argv_correct = icmp eq ptr %argv, @probe_argv
  %is_one = icmp eq i32 %worker_id, 1
  %is_two = icmp eq i32 %worker_id, 2
  %context = select i1 %is_one, ptr @context_worker_one, ptr @context_worker_two
  ; Lexical publication and explicit hooks share one per-instance cell.
  %previous = load ptr, ptr @jai_current_context, align 8
  store ptr %context, ptr @jai_current_context, align 8
  %current = call ptr @jai_runtime_current_context()
  %published = icmp eq ptr %current, %context
  ; Change the binding so a no-op push/pop cannot satisfy restoration.
  %nested = select i1 %is_one, ptr @context_worker_two, ptr @context_worker_one
  call void @jai_runtime_push_context(ptr %nested)
  %inside = call ptr @jai_runtime_current_context()
  %pushed = icmp eq ptr %inside, %nested
  %context_correct = and i1 %published, %pushed
  call void @wasm_context_checkpoint(i32 %worker_id, i32 0, ptr %inside)
  call void @jai_runtime_pop_context()
  %current_after_checkpoint = call ptr @jai_runtime_current_context()
  %context_preserved = icmp eq ptr %current_after_checkpoint, %context
  call void @wasm_context_checkpoint(i32 %worker_id, i32 1, ptr %current_after_checkpoint)
  store ptr %previous, ptr @jai_current_context, align 8
  %empty = call ptr @jai_runtime_current_context()
  %context_cleared = icmp eq ptr %empty, null
  %id_valid = or i1 %is_one, %is_two
  %checks0 = and i1 %argc_correct, %argv_correct
  %checks1 = and i1 %context_correct, %context_preserved
  %checks2 = and i1 %checks0, %checks1
  %checks3 = and i1 %id_valid, %context_cleared
  %checks = and i1 %checks2, %checks3
  %result = select i1 %checks, i64 42, i64 0
  ret i64 %result
}
"#;
    let root = jai_test_support::TestRoot::new("wasm-hosted-startup");
    let startup_object = root.join("startup.o");
    let fixture_object = root.join("fixture.o");
    let output = root.join("module.wasm");
    let toolchain = required_toolchain();
    let options = LlvmCodegenOptions {
        target_features: Some("+atomics,+bulk-memory".into()),
        ..LlvmCodegenOptions::default()
    };
    let startup_bytes = {
        let mut counters = jai_base::BuildCounters::default();
        let bytes = counters
            .with_active(|| startup.compile_object(&toolchain, &target, &options))
            .unwrap();
        use jai_base::BuildCounter;
        let count = |event| {
            counters
                .buckets()
                .iter()
                .map(|bucket| bucket.values.get(event))
                .sum::<u64>()
        };
        assert_eq!(count(BuildCounter::LlvmParsePhases), 0);
        assert_eq!(count(BuildCounter::LlvmTextBytes), 0);
        assert_eq!(count(BuildCounter::LlvmObjectPhases), 1);
        bytes
    };
    let llvm = toolchain.prepare_process(LlvmOutputFormat::Object).unwrap();
    let context = llvm.context().unwrap();
    let fixture = context.parse_ir(fixture_ir, "startup probe").unwrap();
    let helpers = context.module("wasm comparison").unwrap();
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
    let cache = crate::types::TypeCache::new(&emitter, &context);
    crate::function::comparison::memcmp_endpoint(&cache, &helpers, "__jai_wasm_memcmp")
        .unwrap()
        .as_value()
        .unwrap()
        .set_linkage(jai_llvm::Linkage::External)
        .unwrap();
    let (fixture_bytes, _) = toolchain
        .compile_module(
            &llvm,
            fixture.link(helpers).unwrap(),
            Vec::new(),
            &target,
            &options,
            LlvmOutputFormat::Object,
            &[],
        )
        .unwrap();
    std::fs::write(&startup_object, startup_bytes).unwrap();
    std::fs::write(&fixture_object, fixture_bytes).unwrap();
    let mut plan = jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &output, target)
        .with_exports([
            "probe_start",
            "probe_worker",
            "context_one_address",
            "context_two_address",
            "__heap_base",
        ]);
    plan.raw_args.extend([
        "--import-memory".into(),
        "--shared-memory".into(),
        "--max-memory=524288".into(),
    ]);
    plan.objects.extend([startup_object, fixture_object]);
    jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .link(&plan)
        .unwrap();

    let node = std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into());
    let runner = root.join("wasm-shared-startup.mjs");
    std::fs::write(&runner, include_str!("wasm_shared_startup.mjs")).unwrap();
    let execution = Command::new("timeout")
        .arg("20s")
        .arg(node)
        .arg(runner)
        .arg(&output)
        .output()
        .unwrap();
    assert!(
        execution.status.success(),
        "Node wasm startup execution failed:\n{}",
        String::from_utf8_lossy(&execution.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&execution.stdout).trim(), "passed");
}

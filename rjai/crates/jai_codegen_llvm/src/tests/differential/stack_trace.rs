use super::*;

#[test]
fn branch_free_stack_trace_root_and_nested_frames_match_vm_and_native() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"\
root :: () -> s32 {
    node := context.stack_trace;
    if node.next != null || node.call_depth != 1 || node.line_number != 1 return -1;
    expected := (14695981039346656037 ^ cast(u64) node.info.procedure_address) * 1099511628211;
    if node.hash != expected return -2;
    result := leaf();
    if context.stack_trace != node return -3;
    return result;
}
leaf :: () -> s32 {
    node := context.stack_trace;
    if node.next == null || node.call_depth != 2 || node.line_number != 6 return -4;
    if node.next.next != null || node.next.call_depth != 1 return -5;
    expected := (node.next.hash ^ cast(u64) node.info.procedure_address) * 1099511628211;
    if node.hash != expected return -6;
    // Cleanup must restore the incoming head, not reload either mutable link.
    node.next = null;
    context.stack_trace = null;
    return 23;
}
";
        let source=[source.as_slice(), b"\n#program_export \"main\" main :: () -> s32 #c_call { push_context Context.{} {return root();} }".as_slice()].concat();
        let root = jai_test_support::TestRoot::new("vm-native-stack-trace");
        let source_path = root.join("trace.jai");
        std::fs::write(&source_path, source).unwrap();
        let built = jai_session::build_native_program(&source_path, &jai_session::SessionConfig {
            module_dirs: vec![
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
            ],
            ..Default::default()
        })
        .unwrap();
        let program = std::sync::Arc::new(built.certified);
        let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
            unreachable!()
        };
        let mut machine = jai_vm::machine::Machine::new().unwrap();
        let result = vm::run(
            &mut machine,
            program.clone(),
            entry,
            &[],
            program.native_inputs().unwrap().data_image(),
        )
        .unwrap();
        assert_eq!(result.iter().next().unwrap().unwrap(), 23i32.to_le_bytes());
        let image = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &built.frozen_target,
        )
        .certified_fixture(&program, &Default::default())
        .unwrap();
        let object = root.join("probe.o");
        std::fs::write(&object, &ir.object).unwrap();
        let startup = root.join("startup.o");
        std::fs::write(
            &startup,
            NativeHostedStartup::context_runtime_only()
                .compile_object(
                    &required_toolchain(),
                    &built.frozen_target,
                    &Default::default(),
                )
                .unwrap(),
        )
        .unwrap();
        let native = root.join(format!("trace{}", std::env::consts::EXE_SUFFIX));
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            &native,
            built.frozen_target,
        );
        let mut hosted = jai_link::StartupPlan::c_runtime();
        hosted.objects.push(startup);
        plan.startup = Some(hosted);
        plan.objects.push(object);
        required_linker().link(&plan).unwrap();
        assert_eq!(Command::new(native).status().unwrap().code(), Some(23));
    });
}

//! `LinkPlan` validation and the `ld.lld` arguments it renders.

use super::*;

#[test]
fn wasm_plan_uses_wasm_link_flags_and_omits_elf_only_options() {
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "/tmp/module.wasm",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    );
    plan.objects.push("module.o".into());
    let arguments = plan.arguments(&[]).unwrap();
    assert!(arguments.iter().any(|argument| argument == "--no-entry"));
    assert!(arguments.iter().any(|argument| argument == "--gc-sections"));
    for required in [
        "--compress-relocations",
        "-m",
        "wasm64",
        "--export-memory",
        "--export-table",
    ] {
        assert!(
            arguments.iter().any(|argument| argument == required),
            "missing {required} from {arguments:?}"
        );
    }
    assert!(
        arguments
            .iter()
            .all(|argument| argument != "--import-memory"),
        "{arguments:?}"
    );
    for worker_export in [
        "--export-if-defined=__wasm_init_tls",
        "--export-if-defined=__tls_size",
        "--export-if-defined=__tls_align",
        "--export-if-defined=__stack_pointer",
        "--export-if-defined=__jai_wasm_stack_floor",
    ] {
        assert!(
            arguments.iter().all(|argument| argument != worker_export),
            "{worker_export} leaked into {arguments:?}"
        );
    }
    assert!(
        arguments
            .iter()
            .all(|argument| argument != "--allow-undefined"),
        "{arguments:?}"
    );
    assert!(
        arguments.iter().all(|argument| {
            !matches!(
                argument.to_string_lossy().as_ref(),
                "--build-id=none" | "--eh-frame-hdr" | "-pie" | "--dynamic-linker"
            )
        }),
        "{arguments:?}"
    );
    plan.keep_debug_info = true;
    assert!(
        !plan
            .arguments(&[])
            .unwrap()
            .iter()
            .any(|a| a == "--compress-relocations")
    );
    plan.keep_debug_info = false;
    plan.output_kind = OutputKind::Relocatable;
    assert!(
        !plan
            .arguments(&[])
            .unwrap()
            .iter()
            .any(|a| a == "--compress-relocations")
    );
}

#[test]
fn wasm_dynamic_library_is_emitted_as_a_hosted_module() {
    let mut plan = LinkPlan::new(
        OutputKind::SharedLibrary,
        "/tmp/module-library.wasm",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    )
    .with_exports(["module_entry"]);
    plan.objects.push("module.o".into());

    let arguments = plan.arguments(&[]).unwrap();
    for required in [
        "-m",
        "wasm64",
        "--no-entry",
        "--export-memory",
        "--export-table",
        "--export",
        "module_entry",
    ] {
        assert!(
            arguments.iter().any(|argument| argument == required),
            "missing {required} from {arguments:?}"
        );
    }
    assert!(
        arguments
            .iter()
            .all(|argument| argument != "--import-memory"),
        "{arguments:?}"
    );
    assert!(
        arguments
            .iter()
            .all(|argument| argument != "--allow-undefined"),
        "{arguments:?}"
    );
    assert!(
        arguments.iter().all(|argument| argument != "--shared"),
        "{arguments:?}"
    );
}

#[test]
fn wasm_plan_preserves_explicit_host_memory_and_shared_memory_intent() {
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "/tmp/host-memory.wasm",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    );
    plan.objects.push("module.o".into());
    plan.raw_args.extend([
        OsString::from("--import-memory"),
        OsString::from("--shared-memory"),
        OsString::from("--max-memory=1048576"),
    ]);

    let arguments = plan.arguments(&[]).unwrap();
    for required in [
        "--no-entry",
        "--export-memory",
        "--import-memory",
        "--shared-memory",
        "--max-memory=1048576",
        "--export-if-defined=__wasm_init_tls",
        "--export-if-defined=__tls_size",
        "--export-if-defined=__tls_align",
        "--export-if-defined=__stack_pointer",
        "--export-if-defined=__jai_wasm_stack_floor",
    ] {
        assert!(
            arguments.iter().any(|argument| argument == required),
            "missing {required} from {arguments:?}"
        );
    }
}

#[test]
fn wasm_relocatable_output_leaves_final_memory_policy_to_its_external_linker() {
    let mut plan = LinkPlan::new(
        OutputKind::Relocatable,
        "/tmp/module.o",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    );
    plan.objects.push("module.o".into());

    let arguments = plan.arguments(&[]).unwrap();
    assert!(arguments.iter().any(|argument| argument == "-r"));
    for final_image_flag in [
        "--no-entry",
        "--import-memory",
        "--export-memory",
        "--export-table",
        "--export-if-defined=__jai_wasm_stack_floor",
    ] {
        assert!(
            arguments
                .iter()
                .all(|argument| argument != final_image_flag),
            "{final_image_flag} leaked into {arguments:?}"
        );
    }
}

#[test]
fn coff_plan_refuses_to_render_an_elf_link_command() {
    let mut plan = LinkPlan::new(
        OutputKind::Relocatable,
        "/tmp/bootloader.obj",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64),
    );
    plan.objects.push("bootloader.o".into());
    assert!(matches!(
        plan.arguments(&[]),
        Err(LinkError::Target(message)) if message.contains("COFF") && message.contains("custom linker")
    ));
}

#[test]
fn link_plan_keeps_object_and_library_order() {
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "/tmp/jai-link-order",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects = vec!["a.o".into(), "b.o".into()];
    plan.libraries = vec!["first".into(), "second".into()];
    let mut startup = StartupPlan::new("_start");
    startup.objects.push("startup.o".into());
    plan.startup = Some(startup);
    let arguments = plan.arguments(&[]).unwrap();
    let rendered = arguments
        .iter()
        .map(|argument| argument.to_string_lossy())
        .collect::<Vec<_>>()
        .join(" ");
    assert!(rendered.find("startup.o").unwrap() < rendered.find("a.o").unwrap());
    assert!(rendered.find("a.o").unwrap() < rendered.find("b.o").unwrap());
    assert!(rendered.find("-l first").unwrap() < rendered.find("-l second").unwrap());
}

#[test]
fn link_plan_adds_unwind_headers_only_to_final_linked_images() {
    for output_kind in [
        OutputKind::Executable,
        OutputKind::PositionIndependentExecutable,
        OutputKind::SharedLibrary,
    ] {
        let mut plan = LinkPlan::new(
            output_kind,
            "/tmp/jai-link-eh-frame-header",
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        plan.objects.push("code.o".into());

        let arguments = plan.arguments(&[]).unwrap();
        assert!(
            arguments
                .iter()
                .any(|argument| argument == "--eh-frame-hdr"),
            "{output_kind:?}: {arguments:?}"
        );
        assert!(
            arguments.iter().any(|argument| argument == "--gc-sections"),
            "{output_kind:?}: {arguments:?}"
        );
    }

    let mut relocatable = LinkPlan::new(
        OutputKind::Relocatable,
        "/tmp/jai-link-eh-frame-header.o",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    relocatable.objects.push("code.o".into());
    let arguments = relocatable.arguments(&[]).unwrap();
    assert!(
        !arguments
            .iter()
            .any(|argument| argument == "--eh-frame-hdr")
    );
    assert!(
        !arguments.iter().any(|argument| argument == "--gc-sections"),
        "{arguments:?}"
    );

    let mut archive = LinkPlan::new(
        OutputKind::StaticArchive,
        "/tmp/libjai-link-eh-frame-header.a",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    archive.objects.push("code.o".into());
    archive.exported_symbols = vec!["public_entry".into()];
    assert!(archive.validate().is_ok());
    archive.raw_args.push("--build-id=none".into());
    assert!(matches!(
        archive.validate(),
        Err(LinkError::InvalidPlan(LinkPlanError::StaticArchiveInputs))
    ));

    for output_kind in [
        OutputKind::LlvmBitcode,
        OutputKind::LlvmIr,
        OutputKind::NoLink,
    ] {
        let mut plan = LinkPlan::new(
            output_kind,
            "/tmp/jai-link-eh-frame-header-nolink",
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        plan.objects.push("code.o".into());
        assert!(matches!(
            plan.arguments(&[]),
            Err(LinkError::InvalidPlan(LinkPlanError::NonLinkOutput))
        ));
    }
}

#[test]
fn link_plan_keeps_additional_arguments_before_owned_output_and_inputs() {
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "/tmp/jai-link-args",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.raw_args = vec!["-z".into(), "now".into(), "--no-eh-frame-hdr".into()];
    plan.objects.push("code.o".into());
    let arguments = plan.arguments(&[]).unwrap();
    let z = arguments
        .iter()
        .position(|argument| argument == "-z")
        .unwrap();
    let unwind_header = arguments
        .iter()
        .position(|argument| argument == "--eh-frame-hdr")
        .unwrap();
    let unwind_header_opt_out = arguments
        .iter()
        .position(|argument| argument == "--no-eh-frame-hdr")
        .unwrap();
    let output = arguments
        .iter()
        .position(|argument| argument == "-o")
        .unwrap();
    let object = arguments
        .iter()
        .position(|argument| argument == "code.o")
        .unwrap();
    assert!(unwind_header < z && z < unwind_header_opt_out);
    assert!(unwind_header_opt_out < output && output < object);
}

#[test]
fn link_plan_keeps_archive_inputs_between_objects_and_libraries() {
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "/tmp/jai-link-archive-input",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push("code.o".into());
    plan.archive_inputs.push("libprivate.a".into());
    plan.libraries.push("m".into());
    let arguments = plan.arguments(&[]).unwrap();
    let object = arguments
        .iter()
        .position(|argument| argument == "code.o")
        .unwrap();
    let archive = arguments
        .iter()
        .position(|argument| argument == "libprivate.a")
        .unwrap();
    let library = arguments
        .iter()
        .position(|argument| argument == "m")
        .unwrap();
    assert!(object < archive && archive < library);
}

#[test]
fn link_plan_models_shared_and_static_output_contracts() {
    let mut shared = LinkPlan::new(
        OutputKind::SharedLibrary,
        "/tmp/libjai.so",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    shared.objects.push("code.o".into());
    shared.libraries.push("m".into());
    let arguments = shared.arguments(&[]).unwrap();
    assert!(arguments.iter().any(|argument| argument == "-shared"));

    let mut static_archive = LinkPlan::new(
        OutputKind::StaticArchive,
        "/tmp/libjai.a",
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    static_archive.objects.push("code.o".into());
    assert!(matches!(
        static_archive.arguments(&[]),
        Err(LinkError::InvalidPlan(
            LinkPlanError::StaticArchiveArguments
        ))
    ));
    static_archive.search_paths.push("my library".into());
    assert!(matches!(
        static_archive.validate(),
        Err(LinkError::InvalidPlan(LinkPlanError::StaticArchiveInputs))
    ));
    static_archive.target = jai_semantic_model::FrozenTarget::resolve(
        jai_semantic_model::Target::LinuxX64,
        None,
        jai_semantic_model::TargetDelivery::CustomLink,
    )
    .unwrap();
    static_archive.validate().unwrap();
    static_archive.startup = Some(StartupPlan::new("_start"));
    assert!(matches!(
        static_archive.validate(),
        Err(LinkError::InvalidPlan(
            LinkPlanError::StartupForNonExecutable
        ))
    ));
}

//! Running the link: response files, the interpreter decision, the
//! hosted C ABI, and real `ld.lld`/`llvm-ar` outputs.

use super::*;
use crate::elf_linkage::{ElfLinkage, elf_interpreter, elf_linkage};
#[cfg(unix)]
use crate::invocation::RESPONSE_FILE_THRESHOLD;

const NATIVE_ELF_X64: bool = matches!(Target::HOST, Target::LinuxX64);

fn elf_clang() -> Command {
    let mut clang = Command::new(jai_test_support::require_cross_clang());
    clang.args(["-target", Target::LinuxX64.default_triple()]);
    clang
}

// A named library also requests the target system library directory. Cross
// hosts without a Linux SDK can still link our self-contained ELF inputs.
fn has_linux_c_inputs() -> bool {
    NATIVE_ELF_X64 || std::env::var_os("JAI_LINUX_X64_SYSROOT").is_some()
}

#[test]
fn prepare_validates_the_plan_without_requiring_a_builtin_linker() {
    let root = jai_test_support::TestRoot::new("prepare-invalid-plan");
    let linker = LldLinker::select_tools(None, None, None, None, &[]);
    let target = jai_semantic_model::FrozenTarget::resolve(
        Target::MacosArm64,
        None,
        jai_semantic_model::TargetDelivery::CustomLink,
    )
    .unwrap();
    let mut plan = LinkPlan::new(OutputKind::LlvmIr, root.join("output"), target);
    plan.objects.push(root.join("input.o"));
    assert!(matches!(
        linker.prepare(&plan),
        Err(LinkError::InvalidPlan(LinkPlanError::NonLinkOutput))
    ));

    // The built-in Darwin linker does not produce relocatable output, but
    // preparation also serves custom linkers and must not apply that limit.
    plan.output_kind = OutputKind::Relocatable;
    assert!(linker.prepare(&plan).is_ok());
}

#[test]
fn direct_link_checks_cancellation_then_plan_then_tool() {
    let root = jai_test_support::TestRoot::new("link-plan-precedence");
    let linker = LldLinker::select_tools(None, None, None, None, &[]);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        PathBuf::new(),
        jai_semantic_model::FrozenTarget::of(Target::LinuxX64),
    );
    plan.objects.push(root.join("input.o"));
    assert!(matches!(
        linker.link(&plan),
        Err(LinkError::InvalidPlan(LinkPlanError::EmptyOutputPath))
    ));

    let (canceller, mut cancellation) = link_cancellation();
    canceller.cancel().unwrap();
    assert!(matches!(
        linker.link_with_control(&plan, LinkControl {
            cancellation: Some(&mut cancellation),
            ..LinkControl::default()
        }),
        Err(LinkError::Cancelled)
    ));

    plan.output_path = root.join("output");
    assert!(matches!(
        linker.link(&plan),
        Err(LinkError::ToolNotFound { tool, .. }) if tool == "ld.lld"
    ));
}

#[test]
#[cfg(unix)]
fn long_link_spills_ordered_arguments_to_a_response_file() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("link-response");
    let script = root.join("linker.sh");
    let capture = root.join("argv");
    let response_copy = root.join("response");
    let output = root.join("output");
    std::fs::write(&script, format!(
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncase \"$1\" in @*) cp \"${{1#@}}\" '{}' ;; esac\ntouch '{}'\n",
        capture.display(), response_copy.display(), output.display()
    )).unwrap();
    let mut permissions = std::fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).unwrap();

    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.raw_args
        .push(OsString::from("x".repeat(RESPONSE_FILE_THRESHOLD)));
    plan.objects.push("startup.o".into());
    plan.archive_inputs.push("member.a".into());
    let library_arg = if has_linux_c_inputs() {
        plan.raw_args.extend(["-l".into(), "raw".into()]);
        plan.search_paths.push("my library".into());
        plan.libraries.push("m".into());
        "\"-l\"\n\"m\""
    } else {
        plan.archive_inputs.push("libm.a".into());
        "\"libm.a\""
    };
    let artifact = LldLinker::new(&script).link(&plan).unwrap();
    assert_eq!(artifact.path, output);

    let command_line = std::fs::read_to_string(&capture).unwrap();
    assert!(command_line.starts_with('@'));
    let response_path = Path::new(command_line.trim().strip_prefix('@').unwrap());
    let response = std::fs::read_to_string(&response_copy).unwrap();
    let additional = format!("\"{}\"", "x".repeat(RESPONSE_FILE_THRESHOLD));
    assert!(response.find(&additional).unwrap() < response.find("\"-o\"").unwrap());
    assert!(response.find("\"startup.o\"").unwrap() < response.find("\"member.a\"").unwrap());
    assert!(response.find("\"member.a\"").unwrap() < response.find(library_arg).unwrap());
    if has_linux_c_inputs() {
        let mut args = response.lines().skip_while(|&arg| arg != "\"-L\"");
        assert_eq!(args.nth(1), Some("\"my library\""));
    }
    assert!(
        !response_path.exists(),
        "the response file survived its completed linker invocation: {}",
        response_path.display()
    );
}

#[test]
#[cfg(unix)]
fn response_file_is_removed_after_finished_observer_unwinds() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("link-response-finished-unwind");
    let script = root.join("linker.sh");
    let capture = root.join("argv");
    let response_copy = root.join("response");
    let output = root.join("output");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncase \"$1\" in @*) cp \"${{1#@}}\" '{}' || exit 87 ;; *) exit 88 ;; esac\ntouch '{}'\n",
            capture.display(),
            response_copy.display(),
            output.display()
        ),
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).unwrap();

    let arguments = [OsString::from("x".repeat(RESPONSE_FILE_THRESHOLD))];
    let mut observer_fn = |event| match event {
        LinkerProcessEvent::Starting(_) => Ok(()),
        LinkerProcessEvent::Finished(_) => {
            std::panic::panic_any(String::from("finished observer panic"))
        },
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observer_fn);

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::invocation::invoke_linker(&script, &output, &arguments, &mut observer)
    }))
    .unwrap_err();
    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some("finished observer panic")
    );

    let command_line = std::fs::read_to_string(capture).unwrap();
    let response_path = Path::new(command_line.trim().strip_prefix('@').unwrap());
    assert!(output.is_file());
    assert!(response_copy.is_file());
    assert!(!response_path.exists(), "{}", response_path.display());
    assert!(
        std::fs::read_to_string(response_copy)
            .unwrap()
            .contains(&"x".repeat(RESPONSE_FILE_THRESHOLD))
    );
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn lld_keeps_relocatable_unwind_data_but_only_indexes_final_images() {
    jai_test_support::require_llvm_tools(&["clang", "ld.lld", "llvm-readelf"]);
    let root = jai_test_support::TestRoot::new("lld-links-a-real-direct-entry-elf-object");
    let source = root.join("link.s");
    let object = root.join("link.o");
    let relocatable = root.join("link-relocatable.o");
    let executable = root.join("link");
    std::fs::write(
        &source,
        ".text\n\
         .globl leaf\n.type leaf,@function\nleaf:\n.cfi_startproc\n\
           push %rbp\n.cfi_def_cfa_offset 16\n.cfi_offset %rbp,-16\n\
           mov %rsp,%rbp\nmov $26,%eax\npop %rbp\n.cfi_def_cfa_offset 8\n\
           ret\n.cfi_endproc\n\
         .globl _start\n.type _start,@function\n_start:\n.cfi_startproc\n\
           call leaf\ncmp $26,%eax\njne 1f\nxor %edi,%edi\njmp 2f\n\
         1:\nmov $1,%edi\n2:\nmov $60,%eax\nsyscall\n.cfi_endproc\n",
    )
    .unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["-c"])
            .arg(&source)
            .arg("-o")
            .arg(&object)
            .status()
            .unwrap()
            .success()
    );
    assert_elf_unwind_header(&object, false);

    let mut relocatable_plan = LinkPlan::new(
        OutputKind::Relocatable,
        &relocatable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    relocatable_plan.objects.push(object.clone());
    required_linker().link(&relocatable_plan).unwrap();
    assert_elf_unwind_header(&relocatable, false);

    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    let mut startup = StartupPlan::new("_start");
    startup.objects.push(object);
    plan.startup = Some(startup);
    let artifact = required_linker().link(&plan).unwrap();
    assert_eq!(artifact.path, executable);
    assert_elf_unwind_header(&executable, true);
    let run = Command::new(&executable).status().unwrap();
    assert!(run.success());
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn final_elf_images_get_unwind_headers_and_preserve_linker_opt_out() {
    jai_test_support::require_llvm_tools(&["ld.lld", "llvm-readelf"]);
    let root = jai_test_support::TestRoot::new("final-elf-unwind-header");
    let source = root.join("main.c");
    let object = root.join("main.o");
    std::fs::write(
        &source,
        "__attribute__((noinline)) static int leaf(void) {\n\
         volatile int first = 7;\n\
         volatile int second = 19;\n\
         return first + second;\n\
         }\n\
         __attribute__((noinline)) static int middle(void) { return leaf(); }\n\
         int main(void) { return middle() == 26 ? 0 : 1; }\n",
    )
    .unwrap();
    let compile = Command::new(jai_test_support::require_host_tool("cc"))
        .args(["-g", "-O0", "-fno-omit-frame-pointer", "-fPIC", "-c"])
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "{}",
        String::from_utf8_lossy(&compile.stderr)
    );

    let linker = required_linker();
    let executable = root.join("hosted");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    plan.startup = Some(StartupPlan::c_runtime());
    linker.link(&plan).unwrap();
    assert_elf_unwind_header(&executable, true);
    assert!(Command::new(&executable).status().unwrap().success());

    let pie = root.join("hosted-pie");
    let mut plan = LinkPlan::new(
        OutputKind::PositionIndependentExecutable,
        &pie,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    plan.startup = Some(StartupPlan::c_runtime());
    linker.link(&plan).unwrap();
    assert_elf_unwind_header(&pie, true);
    assert!(Command::new(&pie).status().unwrap().success());

    let shared = root.join("libhosted.so");
    let mut plan = LinkPlan::new(
        OutputKind::SharedLibrary,
        &shared,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    linker.link(&plan).unwrap();
    assert_elf_unwind_header(&shared, true);

    let no_header = root.join("hosted-no-header");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &no_header,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object);
    plan.startup = Some(StartupPlan::c_runtime());
    plan.raw_args.push("--no-eh-frame-hdr".into());
    linker.link(&plan).unwrap();
    assert_elf_unwind_header(&no_header, false);
    assert!(Command::new(&no_header).status().unwrap().success());
}

#[test]
fn garbage_collected_function_debug_ranges_verify_without_retaining_code() {
    let root = jai_test_support::TestRoot::new("link-debug-tombstones");
    let source = root.join("probe.c");
    let object = root.join("probe.o");
    let executable = root.join("probe");
    std::fs::write(
        &source,
        "int discarded_first(void) { return 17; }\n\
         int discarded_second(void) { return 19; }\n\
         int main(void) { return 0; }\n",
    )
    .unwrap();
    let compile = elf_clang()
        .args(["-c", "-g", "-gdwarf-4", "-ffunction-sections", "-O0"])
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "{}",
        String::from_utf8_lossy(&compile.stderr)
    );
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object);
    plan.startup = Some(if has_linux_c_inputs() {
        StartupPlan::c_runtime()
    } else {
        StartupPlan::new("main")
    });
    plan.keep_debug_info = true;
    required_linker().link(&plan).unwrap();

    let symbols = Command::new(jai_test_support::require_llvm_tool("llvm-nm"))
        .arg(&executable)
        .output()
        .unwrap();
    assert!(symbols.status.success());
    let symbols = String::from_utf8_lossy(&symbols.stdout);
    assert!(
        symbols.lines().any(|line| line.ends_with(" T main")),
        "{symbols}"
    );
    assert!(!symbols.contains("discarded_first"), "{symbols}");
    assert!(!symbols.contains("discarded_second"), "{symbols}");
    let verify = Command::new(jai_test_support::require_llvm_tool("llvm-dwarfdump"))
        .arg("--verify")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        verify.status.success(),
        "{}{}",
        String::from_utf8_lossy(&verify.stdout),
        String::from_utf8_lossy(&verify.stderr)
    );
    if NATIVE_ELF_X64 {
        assert!(Command::new(&executable).status().unwrap().success());
    }
}

#[test]
fn lld_uses_the_linked_elf_to_select_an_interpreter() {
    jai_test_support::require_llvm_tool("ld.lld");
    let root = jai_test_support::TestRoot::new("link-elf-linkage");
    let startup_source = root.join("startup.s");
    let startup_object = root.join("startup.o");
    let caller_source = root.join("caller.s");
    let caller_object = root.join("caller.o");
    let provider_source = root.join("provider.c");
    let provider_object = root.join("provider.o");
    let provider = root.join("libprovider.so");
    let static_output = root.join("static");
    let as_needed_output = root.join("as-needed");
    let dynamic_output = root.join("dynamic");
    std::fs::write(
        &startup_source,
        ".text\n.globl _start\n_start:\n  mov $60, %rax\n  xor %rdi, %rdi\n  syscall\n",
    )
    .unwrap();
    std::fs::write(
        &caller_source,
        ".text\n.globl _start\n_start:\n  call provider\n  mov $60, %rax\n  xor %rdi, %rdi\n  syscall\n",
    )
    .unwrap();
    std::fs::write(&provider_source, "void provider(void) {}\n").unwrap();
    for (source, object) in [
        (&startup_source, &startup_object),
        (&caller_source, &caller_object),
    ] {
        assert!(
            elf_clang()
                .args(["-c"])
                .arg(source)
                .arg("-o")
                .arg(object)
                .status()
                .unwrap()
                .success()
        );
    }
    assert!(
        elf_clang()
            .args(["-fPIC", "-c"])
            .arg(&provider_source)
            .arg("-o")
            .arg(&provider_object)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(jai_test_support::require_llvm_tool("ld.lld"))
            .args(["-shared", "-o"])
            .arg(&provider)
            .arg(&provider_object)
            .status()
            .unwrap()
            .success()
    );

    let mut static_plan = LinkPlan::new(
        OutputKind::Executable,
        &static_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    static_plan.startup = Some(StartupPlan::new("_start"));
    static_plan
        .startup
        .as_mut()
        .unwrap()
        .objects
        .push(startup_object.clone());
    required_linker().link(&static_plan).unwrap();
    assert_eq!(
        elf_linkage(&static_output).unwrap(),
        Some(ElfLinkage::Static)
    );
    let static_headers = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-W", "-l"])
        .arg(&static_output)
        .output()
        .unwrap();
    assert!(static_headers.status.success());
    assert!(!String::from_utf8_lossy(&static_headers.stdout).contains(" INTERP "));
    let static_section = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-W", "-S"])
        .arg(&static_output)
        .output()
        .unwrap();
    assert!(static_section.status.success());
    let sections = String::from_utf8_lossy(&static_section.stdout);
    assert!(sections.contains(" .text "), "{sections}");
    assert!(!sections.contains(" DYNAMIC "), "{sections}");

    let add_library = |plan: &mut LinkPlan, name: &str| {
        plan.search_paths.push(root.to_path_buf());
        if has_linux_c_inputs() {
            plan.libraries.push(name.into());
        } else {
            plan.objects.push(root.join(format!("lib{name}.so")));
        }
    };
    let mut as_needed_plan = LinkPlan::new(
        OutputKind::Executable,
        &as_needed_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    as_needed_plan.raw_args.push("--as-needed".into());
    add_library(&mut as_needed_plan, "provider");
    as_needed_plan.startup = Some(StartupPlan::new("_start"));
    as_needed_plan
        .startup
        .as_mut()
        .unwrap()
        .objects
        .push(startup_object.clone());
    required_linker().link(&as_needed_plan).unwrap();
    assert_eq!(
        elf_linkage(&as_needed_output).unwrap(),
        Some(ElfLinkage::Dynamic),
        "lld retains PT_DYNAMIC even when as-needed discards DT_NEEDED"
    );
    let as_needed_dynamic = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-W", "-d"])
        .arg(&as_needed_output)
        .output()
        .unwrap();
    assert!(as_needed_dynamic.status.success());
    assert!(!String::from_utf8_lossy(&as_needed_dynamic.stdout).contains("(NEEDED)"));

    let script_archive = root.join("libscript.a");
    let linker_script = root.join("libscript.so");
    let script_output = root.join("script");
    assert!(
        Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
            .args(["rcs"])
            .arg(&script_archive)
            .arg(&provider_object)
            .status()
            .unwrap()
            .success()
    );
    std::fs::write(&linker_script, b"GROUP ( libscript.a )\n").unwrap();
    let mut script_plan = LinkPlan::new(
        OutputKind::Executable,
        &script_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    add_library(&mut script_plan, "script");
    script_plan.startup = Some(StartupPlan::new("_start"));
    script_plan
        .startup
        .as_mut()
        .unwrap()
        .objects
        .push(caller_object.clone());
    required_linker().link(&script_plan).unwrap();
    assert_eq!(
        elf_linkage(&script_output).unwrap(),
        Some(ElfLinkage::Static),
        "a linker script selecting a static archive is not a dynamic input"
    );
    if NATIVE_ELF_X64 {
        assert!(Command::new(&script_output).status().unwrap().success());
    }

    let mut dynamic_plan = LinkPlan::new(
        OutputKind::Executable,
        &dynamic_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    add_library(&mut dynamic_plan, "provider");
    dynamic_plan.startup = Some(StartupPlan::new("_start"));
    dynamic_plan
        .startup
        .as_mut()
        .unwrap()
        .objects
        .push(caller_object);
    let mut events = Vec::new();
    let mut observe = |event| {
        events.push(event);
        Ok(())
    };
    required_linker()
        .link_with_process_observer(&dynamic_plan, &mut observe, FileCustody::default())
        .unwrap();
    drop(observe);
    let commands = events
        .iter()
        .filter_map(|event| match event {
            LinkerProcessEvent::Starting(command) => Some(command.as_str()),
            LinkerProcessEvent::Finished(_) => None,
        })
        .collect::<Vec<_>>();
    let elapsed = events
        .iter()
        .filter_map(|event| match event {
            LinkerProcessEvent::Starting(_) => None,
            LinkerProcessEvent::Finished(elapsed) => Some(*elapsed),
        })
        .sum::<std::time::Duration>();
    assert_eq!(commands.len(), 2, "{events:?}");
    assert!(!commands[0].contains("--dynamic-linker"), "{commands:?}");
    assert!(commands[1].contains("--dynamic-linker"), "{commands:?}");
    assert!(!elapsed.is_zero(), "{events:?}");
    assert_eq!(
        elf_linkage(&dynamic_output).unwrap(),
        Some(ElfLinkage::Dynamic)
    );
    let dynamic_headers = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-W", "-l"])
        .arg(&dynamic_output)
        .output()
        .unwrap();
    assert!(dynamic_headers.status.success());
    assert!(String::from_utf8_lossy(&dynamic_headers.stdout).contains(" INTERP "));
    let dynamic_section = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-W", "-d"])
        .arg(&dynamic_output)
        .output()
        .unwrap();
    assert!(dynamic_section.status.success());
    assert!(String::from_utf8_lossy(&dynamic_section.stdout).contains("(NEEDED)"));
    if NATIVE_ELF_X64 {
        let run = Command::new(&dynamic_output)
            .env("LD_LIBRARY_PATH", root.path())
            .status()
            .unwrap();
        assert!(run.success());
    }
}

#[test]
fn elf_linkage_keeps_elf32_and_non_native_program_header_strides() {
    let root = jai_test_support::TestRoot::new("elf-linkage-32-bit-short-stride");
    let image = root.join("dynamic.elf");
    synthetic_elf32(&image, object::elf::PT_DYNAMIC, 4);
    assert_eq!(
        crate::elf_linkage::elf_linkage(&image).unwrap(),
        Some(crate::elf_linkage::ElfLinkage::Dynamic)
    );

    let oversized_image = root.join("oversized-stride.elf");
    synthetic_elf_with_stride(&oversized_image, object::elf::PT_DYNAMIC, 64);
    assert_eq!(
        crate::elf_linkage::elf_linkage(&oversized_image).unwrap(),
        Some(crate::elf_linkage::ElfLinkage::Dynamic)
    );
}

#[test]
fn linker_command_display_preserves_argument_boundaries() {
    let command = crate::invocation::command_string(Path::new("/tmp/linker path/ld.lld"), &[
        OsString::from("-o"),
        OsString::from("build output/program"),
    ]);
    assert_eq!(
        command,
        "\"/tmp/linker path/ld.lld\" \"-o\" \"build output/program\""
    );
}

#[test]
fn linker_observer_reports_only_processes_that_spawned() {
    let root = jai_test_support::TestRoot::new("linker-observer-spawn-failure");
    let mut events = Vec::new();
    let mut observe = |event| {
        events.push(event);
        Ok(())
    };
    let mut observer: Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>> =
        Some(&mut observe);
    let error = crate::invocation::invoke_linker(
        &root.join("missing-linker"),
        &root.join("missing-output"),
        &[],
        &mut observer,
    )
    .unwrap_err();
    assert!(matches!(error, LinkError::Spawn { .. }), "{error:?}");
    assert!(events.is_empty(), "{events:?}");
}

#[test]
fn split_development_archives_link_and_execute() {
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let root = jai_test_support::TestRoot::new("link-split-native");
    let archives = development_archives(
        &root,
        "long long __jai_test_foreign_abi_pair_sum(long long x, long long y) { return x + y; }",
        "int jai_runtime_abi_version(void) { return 1; }",
    );
    let executable = root.join(format!("native{}", std::env::consts::EXE_SUFFIX));
    let (mut startup, object) = if NATIVE_ELF_X64 {
        let source = root.join("start.s");
        let object = root.join("start.o");
        std::fs::write(&source, ".text\n.globl _start\n.type _start,@function\n_start:\n    mov $3, %rdi\n    mov $4, %rsi\n    call __jai_test_foreign_abi_pair_sum\n    cmp $7, %rax\n    jne .Lfail\n    call jai_runtime_abi_version\n    cmp $1, %eax\n    jne .Lfail\n    xor %edi, %edi\n    mov $60, %eax\n    syscall\n.Lfail:\n    mov $1, %edi\n    mov $60, %eax\n    syscall\n").unwrap();
        assert!(
            elf_clang()
                .args(["-c", "-ffreestanding", "-o"])
                .arg(&object)
                .arg(&source)
                .status()
                .unwrap()
                .success()
        );

        (StartupPlan::new("_start"), object)
    } else {
        let object = compile_fixture(
            &root,
            Target::HOST,
            "caller",
            r#"
            extern long long __jai_test_foreign_abi_pair_sum(long long, long long);
            extern int jai_runtime_abi_version(void);
            int main(void) {
                return __jai_test_foreign_abi_pair_sum(3, 4) != 7 || jai_runtime_abi_version() != 1;
            }
        "#,
        );
        (StartupPlan::c_runtime(), object)
    };
    let linker = required_linker().with_development_archives(archives);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(Target::HOST),
    );
    startup.objects.push(object);
    plan.startup = Some(startup);
    linker.link(&plan).unwrap();
    assert!(Command::new(&executable).status().unwrap().success());
}

#[test]
fn archive_tool_creates_a_deterministic_static_library_when_available() {
    jai_test_support::require_llvm_tool("llvm-ar");
    let root = jai_test_support::TestRoot::new(
        "archive-tool-creates-a-deterministic-static-library-when-available",
    );
    let source = root.join("link-archive.s");
    let object = root.join("link-archive.o");
    let archive = root.join("link-archive.a");
    let archive_again = root.join("link-archive-again.a");
    std::fs::write(
        &source,
        ".text\n.globl jai_archive_symbol\njai_archive_symbol:\n  ret\n",
    )
    .unwrap();
    assert!(
        elf_clang()
            .args(["-c"])
            .arg(&source)
            .arg("-o")
            .arg(&object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = LinkPlan::new(
        OutputKind::StaticArchive,
        &archive,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let artifact = required_linker().link(&plan).unwrap();
    assert_eq!(artifact.output_kind, OutputKind::StaticArchive);
    let mut second_plan = LinkPlan::new(
        OutputKind::StaticArchive,
        &archive_again,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    second_plan.objects.push(object.clone());
    required_linker().link(&second_plan).unwrap();
    assert_eq!(
        std::fs::read(&archive).unwrap(),
        std::fs::read(&archive_again).unwrap()
    );
    let members = Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
        .args(["t"])
        .arg(&archive)
        .output()
        .unwrap();
    assert!(members.status.success());
    assert_eq!(
        String::from_utf8_lossy(&members.stdout).trim(),
        object.file_name().unwrap().to_string_lossy()
    );
}

#[test]
#[cfg(unix)]
fn static_archive_failure_survives_finished_report_refusal() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("archive-failure-report-precedence");
    let archive_tool = root.join("llvm-ar.sh");
    let captured_arguments = root.join("archive-argv");
    std::fs::write(
        &archive_tool,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprintf 'archive producer failure\\n' >&2\nexit 17\n",
            captured_arguments.display()
        ),
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&archive_tool).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&archive_tool, permissions).unwrap();

    let output = root.join("output.a");
    let first_object = root.join("first.o");
    let second_object = root.join("second.o");
    let mut plan = LinkPlan::new(
        OutputKind::StaticArchive,
        &output,
        jai_semantic_model::FrozenTarget::default(),
    );
    plan.objects
        .extend([first_object.clone(), second_object.clone()]);
    let linker =
        LldLinker::new(root.join("unused-ld.lld")).with_archive_executable(archive_tool.clone());
    let mut events = Vec::new();
    let mut observer = |event| {
        let is_finished = matches!(&event, LinkerProcessEvent::Finished(_));
        events.push(event);
        if is_finished {
            Err("report refused".to_owned())
        } else {
            Ok(())
        }
    };

    let error = linker
        .link_with_process_observer(&plan, &mut observer, FileCustody::default())
        .unwrap_err();
    assert!(
        matches!(
            error.primary(),
            LinkError::Failed {
                stderr,
                ..
            } if stderr == "archive producer failure\n"
        ),
        "{error:?}"
    );
    let received_arguments = std::fs::read_to_string(captured_arguments)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert_eq!(received_arguments, vec![
        "rcsD".to_owned(),
        output.display().to_string(),
        first_object.display().to_string(),
        second_object.display().to_string(),
    ]);
    assert_eq!(events.len(), 2, "{events:?}");
}

#[test]
fn lld_creates_and_recreates_a_real_shared_library_when_available() {
    jai_test_support::require_llvm_tool("ld.lld");
    let root = jai_test_support::TestRoot::new("link-shared");
    let source = root.join("provider.s");
    let object = root.join("provider.o");
    let shared = root.join("libprovider.so");
    let shared_again = root.join("libprovider-again.so");
    std::fs::write(&source, ".text\n.globl jai_shared_symbol\n.type jai_shared_symbol,@function\njai_shared_symbol:\n  mov $7, %eax\n  ret\n").unwrap();
    assert!(
        elf_clang()
            .args(["-fPIC", "-c"])
            .arg(&source)
            .arg("-o")
            .arg(&object)
            .status()
            .unwrap()
            .success()
    );

    for output in [&shared, &shared_again] {
        let mut plan = LinkPlan::new(
            OutputKind::SharedLibrary,
            output,
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        plan.objects.push(object.clone());
        let artifact = required_linker().link(&plan).unwrap();
        assert_eq!(artifact.output_kind, OutputKind::SharedLibrary);
        assert!(artifact.path.is_file());
    }
    assert_eq!(
        std::fs::read(&shared).unwrap(),
        std::fs::read(&shared_again).unwrap()
    );
    let inspected = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-h"])
        .arg(&shared)
        .output()
        .unwrap();
    assert!(inspected.status.success());
    assert!(String::from_utf8_lossy(&inspected.stdout).contains("DYN"));
}

#[cfg(unix)]
/// An invocation's interpreter arguments: `--no-dynamic-linker`, or
/// `--dynamic-linker` and its path.
fn interpreter_decisions(arguments: &[String]) -> Vec<&str> {
    let mut decisions = Vec::new();
    for (index, argument) in arguments.iter().enumerate() {
        match argument.as_str() {
            "--no-dynamic-linker" => decisions.push(argument.as_str()),
            "--dynamic-linker" => {
                decisions.push(argument.as_str());
                decisions.push(arguments[index + 1].as_str());
            },
            _ => {},
        }
    }
    decisions
}

#[cfg(unix)]
enum Image {
    Static,
    Dynamic,
}

#[cfg(unix)]
enum Startup {
    None,
    DirectEntry,
    DirectEntryWithInterpreter(&'static str),
    CRuntime,
}

#[cfg(unix)]
struct InterpreterCase {
    name: &'static str,
    output_kind: OutputKind,
    target: jai_semantic_model::FrozenTarget,
    startup: Startup,
    references_runtime: bool,
    image: Image,
    decisions: &'static [&'static [&'static str]],
}

#[cfg(unix)]
fn frozen_target(
    target: jai_semantic_model::Target,
    triple: &str,
) -> jai_semantic_model::FrozenTarget {
    jai_semantic_model::FrozenTarget::resolve(
        target,
        Some(triple),
        jai_semantic_model::TargetDelivery::Artifact,
    )
    .unwrap()
}

#[test]
#[cfg(unix)]
fn every_link_invocation_carries_exactly_one_interpreter_decision() {
    const NO: &[&str] = &["--no-dynamic-linker"];
    const X86_64: &[&str] = &["--dynamic-linker", "/lib64/ld-linux-x86-64.so.2"];
    const AARCH64: &[&str] = &["--dynamic-linker", "/lib/ld-linux-aarch64.so.1"];
    let cases = [
        InterpreterCase {
            name: "static image from a direct entry is linked once without an interpreter",
            output_kind: OutputKind::Executable,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::DirectEntry,
            references_runtime: false,
            image: Image::Static,
            decisions: &[NO],
        },
        InterpreterCase {
            name: "dynamic image from a direct entry is relinked with the x86-64 loader",
            output_kind: OutputKind::Executable,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::DirectEntry,
            references_runtime: false,
            image: Image::Dynamic,
            decisions: &[NO, X86_64],
        },
        InterpreterCase {
            name: "dynamic AArch64 image is relinked with the AArch64 loader",
            output_kind: OutputKind::Executable,
            target: frozen_target(
                jai_semantic_model::Target::LinuxArm64,
                "aarch64-unknown-linux-gnu",
            ),
            startup: Startup::DirectEntry,
            references_runtime: false,
            image: Image::Dynamic,
            decisions: &[NO, AARCH64],
        },
        InterpreterCase {
            name: "a startup plan's own interpreter replaces the target's",
            output_kind: OutputKind::PositionIndependentExecutable,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::DirectEntryWithInterpreter("/opt/loader.so"),
            references_runtime: false,
            image: Image::Dynamic,
            decisions: &[NO, &["--dynamic-linker", "/opt/loader.so"]],
        },
        InterpreterCase {
            name: "C runtime startup names the loader without a probe link",
            output_kind: OutputKind::Executable,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::CRuntime,
            references_runtime: false,
            image: Image::Dynamic,
            decisions: &[X86_64],
        },
        InterpreterCase {
            name: "startup-less image referencing the runtime names the loader",
            output_kind: OutputKind::Executable,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::None,
            references_runtime: true,
            image: Image::Dynamic,
            decisions: &[X86_64],
        },
        InterpreterCase {
            name: "startup-less static image is linked once without an interpreter",
            output_kind: OutputKind::Executable,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::None,
            references_runtime: false,
            image: Image::Static,
            decisions: &[NO],
        },
        InterpreterCase {
            name: "a shared library carries no interpreter decision",
            output_kind: OutputKind::SharedLibrary,
            target: frozen_target(jai_semantic_model::Target::LinuxX64, "x86_64-pc-linux-gnu"),
            startup: Startup::None,
            references_runtime: false,
            image: Image::Dynamic,
            decisions: &[&[]],
        },
    ];
    let root = jai_test_support::TestRoot::new("link-interpreter");
    let static_image = root.join("static.elf");
    let dynamic_image = root.join("dynamic.elf");
    synthetic_elf(&static_image, 1);
    synthetic_elf(&dynamic_image, 2);
    let runtime_object = reference(
        &root,
        jai_semantic_model::Target::LinuxX64,
        "jai_runtime_hosted_argc",
    );
    let archives = development_archives(&root, "", "");

    let mut mismatches = Vec::new();
    for case in cases {
        let capture = root.join("argv");
        let output = root.join("output");
        if let Err(error) = std::fs::remove_file(&capture)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            panic!("cannot reset linker argument capture: {error}");
        }
        let image = match case.image {
            Image::Static => &static_image,
            Image::Dynamic => &dynamic_image,
        };
        let script = recording_linker(&root, &capture, image, &output);
        let mut plan = LinkPlan::new(case.output_kind, &output, case.target);
        plan.objects.push(if case.references_runtime {
            runtime_object.clone()
        } else {
            root.join("absent.o")
        });
        plan.startup = match case.startup {
            Startup::None => None,
            Startup::DirectEntry => Some(StartupPlan::new("_start")),
            Startup::DirectEntryWithInterpreter(path) => {
                let mut startup = StartupPlan::new("_start");
                startup.dynamic_linker = Some(path.into());
                Some(startup)
            },
            Startup::CRuntime => Some(StartupPlan::c_runtime()),
        };
        let result = LldLinker::new(&script)
            .with_development_archives(archives.clone())
            .link(&plan);
        if case.references_runtime && !NATIVE_ELF_X64 {
            // Development archives are host-only, never cross-link inputs.
            assert!(
                matches!(
                    result,
                    Err(LinkError::MissingTargetArchive {
                        target: jai_semantic_model::Target::LinuxX64,
                        ..
                    })
                ),
                "{result:?}"
            );
            assert!(!capture.exists());
            continue;
        }
        if matches!(case.startup, Startup::CRuntime) && !has_linux_c_inputs() {
            assert_missing_linux_sdk(result.unwrap_err());
            assert!(!capture.exists());
            continue;
        }
        if let Err(error) = result {
            mismatches.push(format!("{}: {error:?}", case.name));
            continue;
        }
        let invocations = recorded_invocations(&capture);
        let decisions = invocations
            .iter()
            .map(|arguments| interpreter_decisions(arguments))
            .collect::<Vec<_>>();
        if decisions != case.decisions {
            mismatches.push(format!(
                "{}:\n  expected {:?}\n  actual   {decisions:?}",
                case.name, case.decisions
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn dynamic_linux_targets_name_their_c_library_loader() {
    for (target, triple, loader) in [
        (
            jai_semantic_model::Target::LinuxX64,
            "x86_64-pc-linux-gnu",
            "/lib64/ld-linux-x86-64.so.2",
        ),
        (
            jai_semantic_model::Target::LinuxX64,
            "x86_64-unknown-linux-gnu",
            "/lib64/ld-linux-x86-64.so.2",
        ),
        (
            jai_semantic_model::Target::LinuxX64,
            "amd64-unknown-linux-gnu",
            "/lib64/ld-linux-x86-64.so.2",
        ),
        (
            jai_semantic_model::Target::LinuxArm64,
            "aarch64-unknown-linux-gnu",
            "/lib/ld-linux-aarch64.so.1",
        ),
        (
            jai_semantic_model::Target::LinuxArm64,
            "arm64-unknown-linux-gnu",
            "/lib/ld-linux-aarch64.so.1",
        ),
        (
            jai_semantic_model::Target::LinuxX64,
            "x86_64-unknown-linux-musl",
            "/lib/ld-musl-x86_64.so.1",
        ),
        (
            jai_semantic_model::Target::LinuxX64,
            "x86_64-linux-musl",
            "/lib/ld-musl-x86_64.so.1",
        ),
        (
            jai_semantic_model::Target::LinuxArm64,
            "aarch64-unknown-linux-musl",
            "/lib/ld-musl-aarch64.so.1",
        ),
    ] {
        let target = jai_semantic_model::FrozenTarget::resolve(
            target,
            Some(triple),
            jai_semantic_model::TargetDelivery::Artifact,
        )
        .unwrap();
        assert_eq!(elf_interpreter(&target), Ok(loader), "{target:?}");
    }
    for (target, triple) in [
        (jai_semantic_model::Target::LinuxX64, "x86_64-unknown-none"),
        (
            jai_semantic_model::Target::LinuxX64,
            "x86_64-unknown-linux-elf",
        ),
        (
            jai_semantic_model::Target::WindowsX64,
            "x86_64-pc-windows-msvc",
        ),
    ] {
        let target = jai_semantic_model::FrozenTarget::resolve(
            target,
            Some(triple),
            jai_semantic_model::TargetDelivery::Artifact,
        )
        .unwrap();
        assert!(
            matches!(elf_interpreter(&target), Err(LinkError::Target(ref message)) if message.contains(triple)),
            "{triple}"
        );
    }
    assert!(
        jai_semantic_model::FrozenTarget::resolve(
            jai_semantic_model::Target::LinuxX64,
            Some("riscv64-unknown-linux-gnu"),
            jai_semantic_model::TargetDelivery::Artifact,
        )
        .is_err()
    );
}

#[test]
#[cfg(unix)]
fn wasm_target_selects_wasm_ld_without_elf_interpreter_or_crt_arguments() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("link-wasm-flavor");
    let capture = root.join("argv");
    let wasm_object = root.join("module.wasm");
    let output = root.join("output.wasm");
    std::fs::write(&wasm_object, b"\0asm\x01\0\0\0").unwrap();
    let script = recording_linker(&root, &capture, &wasm_object, &output);
    let wasm_ld = root.join("wasm-ld");
    std::fs::copy(script, &wasm_ld).unwrap();
    let mut permissions = std::fs::metadata(&wasm_ld).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&wasm_ld, permissions).unwrap();

    let search_path = root.path().to_path_buf();
    let linker =
        LldLinker::select_tools(None, None, None, None, std::slice::from_ref(&search_path));
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    );
    plan.objects.push(root.join("module.o"));
    let linked = linker
        .with_jobs(jai_base::WorkerCap::single())
        .link(&plan)
        .unwrap();
    assert_eq!(linked.target, plan.target);
    let arguments = recorded_invocations(&capture).pop().unwrap();
    assert!(arguments.iter().any(|argument| argument == "--threads=1"));
    assert!(arguments.iter().any(|argument| argument == "--no-entry"));
    assert!(arguments.iter().any(|argument| argument == "--gc-sections"));
    assert!(
        arguments.iter().all(|argument| {
            !matches!(
                argument.as_str(),
                "--build-id=none" | "--eh-frame-hdr" | "-pie" | "--dynamic-linker"
            )
        }),
        "{arguments:?}"
    );
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm64_final_link_imports_memory_and_preserves_declared_exports() {
    let llc =
        jai_test_support::resolve_external_tool("llc").expect("LLVM llc is required for wasm64");
    let wasm_ld = jai_test_support::resolve_external_tool("wasm-ld")
        .expect("wasm-ld is required for the wasm64 link contract");
    let root = jai_test_support::TestRoot::new("link-wasm64-module-contract");
    let source = root.join("module.ll");
    let object = root.join("module.o");
    let output = root.join("module.wasm");
    let library_output = root.join("module-library.wasm");
    std::fs::write(
        &source,
        r#"target triple = "wasm64-unknown-unknown"

@message = private constant [1 x i8] c"x", align 1
declare void @wasm_write_string(i64, ptr, i32) "wasm-import-module"="env" "wasm-import-name"="wasm_write_string"

define i64 @published(i64 %value) {
entry:
  %data = getelementptr [1 x i8], ptr @message, i64 0, i64 0
  call void @wasm_write_string(i64 1, ptr %data, i32 0)
  %result = add i64 %value, 1
  ret i64 %result
}
"#,
    )
    .unwrap();
    let compiled = Command::new(llc)
        .args(["-mtriple=wasm64-unknown-unknown", "-filetype=obj"])
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .status()
        .unwrap();
    assert!(compiled.success(), "wasm64 LLVM object compilation failed");

    let search_path = wasm_ld.parent().unwrap().to_path_buf();
    let linker =
        LldLinker::select_tools(None, None, None, None, std::slice::from_ref(&search_path));
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    )
    .with_exports(["published"])
    .with_snapshot_publication(
        jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::Wasm64),
        Vec::new(),
    );
    plan.objects.push(object.clone());
    let runtime = linker.runtime_link_inputs(&plan).unwrap();
    assert!(runtime.archives.is_empty(), "{:?}", runtime.archives);
    assert!(runtime.libraries.is_empty(), "{:?}", runtime.libraries);
    let artifact = linker.link(&plan).unwrap();
    assert_eq!(artifact.path, output);

    let mut library_plan = LinkPlan::new(
        OutputKind::SharedLibrary,
        &library_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    )
    .with_exports(["published"])
    .with_snapshot_publication(
        jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::Wasm64),
        Vec::new(),
    );
    library_plan.objects.push(object.clone());
    let library_runtime = linker.runtime_link_inputs(&library_plan).unwrap();
    assert!(
        library_runtime.archives.is_empty(),
        "{:?}",
        library_runtime.archives
    );
    assert!(
        library_runtime.libraries.is_empty(),
        "{:?}",
        library_runtime.libraries
    );
    assert_eq!(linker.link(&library_plan).unwrap().path, library_output);

    let wasmtime = jai_test_support::resolve_external_tool("wasmtime")
        .expect("Wasmtime is required for the wasm64 link contract");
    for (index, path) in [&output, &library_output].into_iter().enumerate() {
        let validated = Command::new(&wasmtime)
            .args(["compile", "-W", "memory64=y"])
            .arg(path)
            .arg("-o")
            .arg(root.join(format!("validated-{index}.cwasm")))
            .output()
            .unwrap();
        assert!(
            validated.status.success(),
            "Wasmtime rejected {}:\n{}",
            path.display(),
            String::from_utf8_lossy(&validated.stderr)
        );
    }

    let node = std::env::var_os("JAI_WASM_NODE")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            jai_test_support::resolve_external_tool("node").expect("Node is required")
        });
    let script = r#"
const fs = require("node:fs");
const outputs = process.argv.slice(1).map((path) => {
  const module = new WebAssembly.Module(fs.readFileSync(path));
  const imports = WebAssembly.Module.imports(module);
  const exports = WebAssembly.Module.exports(module);
  const importNames = imports.map(({module, name, kind}) => `${module}.${name}:${kind}`).sort();
  if (JSON.stringify(importNames) !== JSON.stringify(["env.wasm_write_string:function"])) {
    throw new Error(`unexpected imports: ${JSON.stringify(importNames)}`);
  }
  const exportNames = exports.map(({name}) => name).sort();
  if (JSON.stringify(exportNames) !== JSON.stringify(["__indirect_function_table", "memory", "published"])) {
    throw new Error(`unexpected exports: ${JSON.stringify(exportNames)}`);
  }
  let memory;
  let observed = "";
  const instance = new WebAssembly.Instance(module, {env: {
    wasm_write_string(count, data, stderr) {
       if (!memory) throw new Error("module-owned memory was not available to output callback");
      if (stderr !== 0) throw new Error("wrong output stream");
      observed += Buffer.from(new Uint8Array(memory.buffer, Number(data), Number(count))).toString();
    }
  }});
  memory = instance.exports.memory;
  const result = instance.exports.published(41n);
  if (result !== 42n || observed !== "x") throw new Error(`wrong result/output: ${result}/${observed}`);
  return {imports: importNames, exports: exportNames, result: String(result), observed};
});
console.log(JSON.stringify(outputs));
"#;
    let execution = Command::new(node)
        .arg("-e")
        .arg(script)
        .arg(&output)
        .arg(&library_output)
        .output()
        .unwrap();
    assert!(
        execution.status.success(),
        "Node memory64 module execution failed:\n{}",
        String::from_utf8_lossy(&execution.stderr)
    );
    let report = String::from_utf8_lossy(&execution.stdout);
    assert!(report.contains("\"result\":\"42\""), "{report}");
    assert!(report.contains("\"observed\":\"x\""), "{report}");
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn wasm64_final_link_rejects_unprovided_helper_symbols() {
    let llc =
        jai_test_support::resolve_external_tool("llc").expect("LLVM llc is required for wasm64");
    let wasm_ld = jai_test_support::resolve_external_tool("wasm-ld")
        .expect("wasm-ld is required for the wasm64 link contract");
    let root = jai_test_support::TestRoot::new("link-wasm64-missing-helper");
    let source = root.join("module.ll");
    let object = root.join("module.o");
    let output = root.join("module.wasm");
    std::fs::write(
        &source,
        r#"target triple = "wasm64-unknown-unknown"

declare void @unprovided_helper()

define void @published() {
entry:
  call void @unprovided_helper()
  ret void
}
"#,
    )
    .unwrap();
    let compiled = Command::new(llc)
        .args(["-mtriple=wasm64-unknown-unknown", "-filetype=obj"])
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .status()
        .unwrap();
    assert!(compiled.success(), "wasm64 LLVM object compilation failed");

    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    )
    .with_exports(["published"]);
    plan.objects.push(object);
    let error = LldLinker::new(wasm_ld).link(&plan).unwrap_err();
    let report = format!("{error:?}");
    assert!(report.contains("unprovided_helper"), "{report}");
    assert!(report.contains("undefined symbol"), "{report}");
}

#[test]
#[cfg(unix)]
fn a_target_without_a_loader_links_static_images_and_rejects_dynamic_ones() {
    let root = jai_test_support::TestRoot::new("link-no-loader");
    let static_image = root.join("static.elf");
    let dynamic_image = root.join("dynamic.elf");
    synthetic_elf(&static_image, 1);
    synthetic_elf(&dynamic_image, 2);
    let output = root.join("output");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::resolve(
            jai_semantic_model::Target::LinuxX64,
            Some("x86_64-unknown-none"),
            jai_semantic_model::TargetDelivery::Hosted,
        )
        .expect("valid freestanding Linux target"),
    );
    plan.objects.push(root.join("absent.o"));
    plan.startup = Some(StartupPlan::new("_start"));

    let linker = LldLinker::new(recording_linker(
        &root,
        &root.join("static-argv"),
        &static_image,
        &output,
    ));
    assert_eq!(linker.link(&plan).unwrap().path, output);

    let linker = LldLinker::new(recording_linker(
        &root,
        &root.join("dynamic-argv"),
        &dynamic_image,
        &output,
    ));
    assert!(
        matches!(linker.link(&plan), Err(LinkError::Target(ref message)) if message.contains("x86_64-unknown-none"))
    );
}

#[cfg(unix)]
fn assert_missing_linux_sdk(error: LinkError) {
    assert!(
        matches!(&error, LinkError::Target(message) if message.contains("JAI_LINUX_X64_SYSROOT")),
        "{error:?}"
    );
}

#[test]
#[cfg(unix)]
fn c_runtime_startup_alone_links_only_the_c_library() {
    let root = jai_test_support::TestRoot::new("link-c-runtime");
    let capture = root.join("argv");
    let output = root.join("output");
    let image = root.join("image.elf");
    synthetic_elf(&image, 2);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(root.join("absent.o"));
    plan.startup = Some(StartupPlan::c_runtime());
    plan.raw_args.extend(["-z", "lazy"].map(OsString::from));
    let result = LldLinker::new(recording_linker(&root, &capture, &image, &output))
        .with_jobs(jai_base::WorkerCap::single())
        .link(&plan);
    if !has_linux_c_inputs() {
        assert_missing_linux_sdk(result.unwrap_err());
        assert!(!capture.exists());
        return;
    }
    result.unwrap();
    let invocations = recorded_invocations(&capture);
    let [arguments] = invocations.as_slice() else {
        panic!("expected one link invocation: {invocations:?}");
    };
    assert!(arguments.iter().any(|arg| arg == "--threads=1"));
    let defaults = arguments
        .windows(4)
        .position(|w| w == ["-z", "relro", "-z", "now"])
        .unwrap();
    let user = arguments
        .windows(2)
        .position(|w| w == ["-z", "lazy"])
        .unwrap();
    assert!(defaults < user);
    assert_eq!(named_libraries(arguments), ["c"], "{arguments:?}");
}

#[test]
#[cfg(unix)]
fn scoped_raw_library_does_not_replace_hosted_libc() {
    if !has_linux_c_inputs() {
        return;
    }
    let root = jai_test_support::TestRoot::new("link-scoped-libc");
    let capture = root.join("argv");
    let output = root.join("output");
    let image = root.join("image.elf");
    synthetic_elf(&image, 2);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(Target::LinuxX64),
    );
    plan.objects.push(root.join("absent.o"));
    plan.startup = Some(StartupPlan::c_runtime());
    plan.raw_args
        .extend(["--push-state", "-Bstatic", "-l", "c", "--pop-state"].map(OsString::from));
    let linker = LldLinker::new(recording_linker(&root, &capture, &image, &output));
    linker.link(&plan).unwrap();
    // A typed library already occupies the required position and state.
    plan.libraries.push("c".into());
    linker.link(&plan).unwrap();
    let invocations = recorded_invocations(&capture);
    assert_eq!(invocations.len(), 2);
    for arguments in invocations {
        let pop = arguments
            .iter()
            .position(|arg| arg == "--pop-state")
            .unwrap();
        assert_eq!(named_libraries(&arguments[..pop]), ["c"]);
        assert_eq!(named_libraries(&arguments[pop..]), ["c"]);
    }
}

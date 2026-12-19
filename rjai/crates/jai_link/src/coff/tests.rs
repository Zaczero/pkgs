//! MSVC argument boundaries and the native DLL-to-console handoff.
use jai_semantic_model::{FrozenTarget, Target};

use super::*;
use crate::StartupPlan;

fn hosted(kind: OutputKind, path: impl Into<PathBuf>) -> LinkPlan {
    LinkPlan::new(
        kind,
        path,
        FrozenTarget::resolve(Target::WindowsX64, None, TargetDelivery::Hosted).unwrap(),
    )
}

#[test]
fn only_logical_msvc_defaults_can_be_left_to_the_archive_consumer() {
    use jai_semantic_model::LinkerLibraryIdentity::*;
    use jai_semantic_model::ResolvedLibraryRequest::External;
    let plan = LinkPlan::new(
        OutputKind::StaticArchive,
        "exports.lib",
        FrozenTarget::resolve(Target::WindowsX64, None, TargetDelivery::Artifact).unwrap(),
    );
    for name in ["Kernel32", "bcrypt", "libc"] {
        assert!(plan.is_msvc_default_library(&External(LogicalName(name.into()))));
    }
    for other in [
        LogicalName("user32".into()),
        SystemFilename("kernel32.lib".into()),
        Path("kernel32.lib".into()),
    ] {
        assert!(!plan.is_msvc_default_library(&External(other)));
    }
    let linux = LinkPlan::new(
        OutputKind::StaticArchive,
        "exports.a",
        FrozenTarget::of(Target::LinuxX64),
    );
    assert!(!linux.is_msvc_default_library(&External(LogicalName("libc".into()))));
}

#[test]
fn console_selects_crt_by_symbol_and_preserves_input_order() {
    let mut plan = hosted(
        OutputKind::PositionIndependentExecutable,
        "program dir/試.exe",
    );
    let mut startup = StartupPlan::c_runtime();
    startup.objects.push("entry.obj".into());
    plan.startup = Some(startup);
    plan.objects.push("app.obj".into());
    plan.search_paths.push("dependency dir".into());
    plan.archive_inputs.push("libfirst.lib".into());
    plan.libraries = ["libc", "user32", ":libextra.LIB"].map(String::from).into();
    plan.raw_args.push("/stack:8388608".into());
    let args = plan.arguments(&[PathBuf::from("runtime.lib")]).unwrap();
    assert!(
        args.windows(6).any(|window| window
            == [
                "entry.obj",
                "app.obj",
                "libfirst.lib",
                "runtime.lib",
                "user32.lib",
                "libextra.LIB"
            ]),
        "{args:?}"
    );
    for arg in [
        "/machine:x64",
        "/subsystem:console",
        "/stack:8388608",
        "/out:program dir/試.exe",
        "/libpath:dependency dir",
        "/debug:none",
        "/noimplib",
        "/defaultlib:msvcrt.lib",
        "/defaultlib:ucrt.lib",
        "/defaultlib:vcruntime.lib",
        "/defaultlib:kernel32.lib",
        "/defaultlib:bcrypt.lib",
    ] {
        assert!(args.iter().any(|a| a == arg), "{args:?}");
    }
    assert!(
        args.iter()
            .all(|arg| !arg.as_encoded_bytes().starts_with(b"/entry:")
                && !arg.as_encoded_bytes().starts_with(b"-")
                && arg != "libc.lib")
    );
    plan.startup = Some(StartupPlan::new("start"));
    assert!(
        plan.arguments(&[])
            .unwrap()
            .iter()
            .any(|arg| arg == "/entry:start")
    );
}

#[test]
fn project_dll_is_a_load_operand_not_a_link_input() {
    let mut plan = hosted(OutputKind::Executable, "consumer.exe");
    plan.objects.push("entry.obj".into());
    plan.archive_inputs.push("peer.dll.lib".into());
    assert!(
        plan.arguments(&[])
            .unwrap()
            .iter()
            .any(|arg| arg == "peer.dll.lib")
    );
    plan.archive_inputs.push("peer.DLL".into());
    assert!(
        matches!(plan.arguments(&[]), Err(LinkError::Target(message)) if message.contains("import library"))
    );
}

#[test]
fn dll_data_and_code_have_different_import_contracts() {
    let mut plan = hosted(OutputKind::SharedLibrary, "dir/module.dll").with_exports(["compute"]);
    plan.objects.push("obj.obj".into());
    plan.exported_data.push("count".into());
    plan.keep_debug_info = true;
    assert!(
        matches!(plan.arguments(&[]), Err(LinkError::Target(message)) if message.contains("PDB"))
    );
    plan.debug_database = Some("dir/module.pdb".into());
    plan.import_library = Some("dir/module.lib".into());
    let args = plan.arguments(&[]).unwrap();
    for arg in [
        "/dll",
        "/export:compute",
        "/export:count,DATA",
        "/implib:dir/module.lib",
        "/debug:full",
        "/pdb:dir/module.pdb",
        "/pdbaltpath:%_PDB%",
    ] {
        assert!(args.iter().any(|a| a == arg), "{args:?}");
    }
    assert!(args.iter().all(|a| a != "/noimplib" && a != "/noentry"));
    plan.target =
        FrozenTarget::resolve(Target::WindowsArm64, None, TargetDelivery::Hosted).unwrap();
    let mut expected = args;
    let machine = expected
        .iter()
        .position(|arg| arg == "/machine:x64")
        .unwrap();
    expected[machine] = "/machine:arm64".into();
    assert_eq!(plan.arguments(&[]).unwrap(), expected);
    plan.exported_symbols.push("alias=other".into());
    assert!(plan.arguments(&[]).is_err());
}

#[test]
fn custom_coff_handoff_never_gets_a_hosted_link() {
    let target = FrozenTarget::resolve(
        Target::LinuxX64,
        Some("x86_64-pc-windows-msvc"),
        TargetDelivery::CustomObject,
    )
    .unwrap();
    let mut plan = LinkPlan::new(OutputKind::Executable, "boot.efi", target);
    plan.objects.push("kernel.obj".into());
    assert!(
        matches!(plan.arguments(&[]), Err(LinkError::Target(message)) if message.contains("custom linker"))
    );
}

#[cfg(all(windows, target_env = "msvc"))]
#[test]
fn native_dll_imports_and_wide_console_entry() {
    use std::process::Command;
    let root = jai_test_support::TestRoot::new("pe-link");
    let compile = |name: &str, body: &str| {
        let source = root.join(format!("{name}.c"));
        let object = root.join(format!("{name}.obj"));
        std::fs::write(&source, body).unwrap();
        let status = Command::new(jai_test_support::require_llvm_tool("clang"))
            .arg(format!("--target={}", Target::HOST.default_triple()))
            .args(["-c", "-g", "-gcodeview", "-fms-runtime-lib=dll"])
            .arg(source)
            .arg("-o")
            .arg(&object)
            .status()
            .unwrap();
        assert!(status.success());
        object
    };
    let linker =
        crate::LldLinker::new("not-the-gnu-linker").with_jobs(jai_base::WorkerCap::single());
    let native =
        |kind, name: &str| LinkPlan::new(kind, root.join(name), FrozenTarget::of(Target::HOST));
    let mut dll = native(OutputKind::SharedLibrary, "sample.dll").with_exports(["twice"]);
    dll.objects.push(compile(
        "sample",
        "int value = 21; int twice(int n) { return n * 2; }",
    ));
    dll.exported_data.push("value".into());
    dll.import_library = Some(root.join("sample.lib"));
    dll.keep_debug_info = true;
    dll.debug_database = Some(root.join("sample.pdb"));
    let target = *dll.target.semantic();
    let dll = dll.with_snapshot_publication(target, Vec::new());
    linker.link(&dll).unwrap();
    let pdb = std::fs::read(dll.debug_database.as_ref().unwrap()).unwrap();
    let marker = b"<Type Name=\"Jai::string\"";
    assert!(pdb.windows(marker.len()).any(|bytes| bytes == marker));
    let mut exe = native(OutputKind::Executable, "wide console.exe");
    exe.objects.push(compile("consumer", r#"
        __declspec(dllimport) extern int value;
        __declspec(dllimport) int twice(int);
        int wmain(int argc, unsigned short **argv) {
            return argc == 2 && argv[1][0] == 0x8a66 && argv[1][1] == 0 && twice(value) == 42 ? 0 : 1;
        }
    "#));
    exe.startup = Some(StartupPlan::c_runtime());
    exe.archive_inputs.push(dll.import_library.unwrap().into());
    let exe = exe.with_snapshot_publication(target, Vec::new());
    linker.link(&exe).unwrap();
    assert!(
        Command::new(exe.output_path)
            .arg("試")
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn sdk_failure_preserves_the_original_error() {
    let stderr = "lld-link: error: could not open 'ucrt.lib': Access is denied.";
    let error = LinkError::Failed {
        tool: "lld-link".into(),
        command: "lld-link startup.obj".into(),
        stderr: stderr.into(),
    };
    assert_eq!(error.stderr(), Some(stderr));
    assert!(error.message().contains("Access is denied."));
    assert!(error.message().contains("set LIB"));
    assert_eq!(
        sdk_diagnostic("lld-link: error: could not open 'local.lib': Access is denied."),
        None
    );
}

//! Finding host linker tools from explicit overrides and PATH.

use jai_base::CompilerDistribution;

use super::*;
use crate::ToolSearchSource;

fn override_candidates(path: &Path) -> Vec<PathBuf> {
    if cfg!(windows) {
        let mut executable = path.as_os_str().to_owned();
        executable.push(".exe");
        vec![executable.into(), path.into()]
    } else {
        vec![path.into()]
    }
}

#[test]
fn external_llvm_download_uses_one_multicall_linker_until_setup_attaches_tools() {
    let root = jai_test_support::TestRoot::new("external-llvm-download");
    let home = root.join("moved 雪");
    let bin = home.join("bin");
    let host = root.join("LLVM bin");
    let other = root.join("other");
    for path in [
        &bin,
        &host,
        &other,
        &home.join("modules/Preload"),
        &home.join("lib/jai"),
    ] {
        std::fs::create_dir_all(path).unwrap();
    }
    std::fs::write(home.join("modules/Preload/module.jai"), []).unwrap();
    let distribution = CompilerDistribution::installed(&home).unwrap();
    let external_name = if cfg!(windows) {
        "lld-link"
    } else {
        "ld64.lld"
    };
    let driver = override_candidates(Path::new(external_name)).remove(0);
    for dir in [&host, &other] {
        std::fs::write(dir.join(&driver), []).unwrap();
        std::fs::write(dir.join(CompilerDistribution::LLVM_AR_FILENAME), []).unwrap();
    }
    let path = [
        PathBuf::from("relative"),
        root.join("empty"),
        host.clone(),
        other,
    ];
    let select = || LldLinker::select_tools(Some(&distribution), None, None, None, &path);
    let bin = distribution.bin_directory().unwrap();
    assert_eq!(
        select().executable(),
        bin.join(CompilerDistribution::LLD_FILENAME)
    );
    std::fs::write(home.join("lib/jai/external-llvm"), b"external").unwrap();
    let external = select();
    let lookup = || {
        crate::tool_resolution::ToolResolution::installed(
            &bin,
            CompilerDistribution::LLD_FILENAME,
            external_name,
            &path,
        )
        .resolve()
    };
    assert_eq!(lookup().unwrap(), host.join(&driver));
    let mut wasm = LinkPlan::new(
        OutputKind::Relocatable,
        root.join("out"),
        jai_semantic_model::FrozenTarget::of(Target::Wasm64),
    );
    wasm.objects.push(root.join("wasm.o"));
    if cfg!(any(windows, target_os = "macos")) {
        assert_eq!(
            external.prepare(&wasm).unwrap().executable(),
            host.join(&driver)
        );
        assert_eq!(external.executable(), host.join(&driver));
        assert_eq!(
            external.archive_executable(),
            host.join(CompilerDistribution::LLVM_AR_FILENAME)
        );
    } else {
        assert_eq!(
            external.executable(),
            bin.join(CompilerDistribution::LLD_FILENAME)
        );
        assert_eq!(
            external.archive_executable(),
            bin.join(CompilerDistribution::LLVM_AR_FILENAME)
        );
    }
    // A marked distribution with no attached linker searches only for its
    // external host driver, even when building a different target.
    let missing = crate::tool_resolution::ToolResolution::installed(
        &bin,
        CompilerDistribution::LLD_FILENAME,
        "rjai-nonexistent-host-tool",
        &[],
    )
    .resolve()
    .unwrap_err();
    assert!(
        matches!(missing, LinkError::ToolNotFound {
        ref tool, source: ToolSearchSource::DistributionExternal, ..
    } if tool == "rjai-nonexistent-host-tool"),
        "{missing:?}"
    );
    let pinned = bin.join(CompilerDistribution::LLD_FILENAME);
    let ar = bin.join(CompilerDistribution::LLVM_AR_FILENAME);
    std::fs::write(&pinned, []).unwrap();
    std::fs::write(&ar, []).unwrap();
    let attached = select();
    assert_eq!(attached.executable(), pinned);
    assert_eq!(attached.archive_executable(), ar);
    #[cfg(unix)]
    {
        std::fs::remove_file(&pinned).unwrap();
        std::os::unix::fs::symlink("gone", &pinned).unwrap();
        let error = lookup().unwrap_err();
        assert!(
            matches!(error, LinkError::ToolNotFound {
                source: ToolSearchSource::DistributionBinEntry,
                ..
            }),
            "{error:?}"
        );
        assert_eq!(select().executable(), pinned);
    }
}

#[test]
fn installed_tools_do_not_fall_back_to_host_candidates() {
    let root = jai_test_support::TestRoot::new("installed-tool-discovery");
    let home = root.join("home");
    let bin = home.join("bin");
    let preload = home.join("modules/Preload");
    let host = root.join("host");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&preload).unwrap();
    std::fs::create_dir_all(&host).unwrap();
    std::fs::write(preload.join("module.jai"), b"").unwrap();
    for name in ["ld.lld", "wasm-ld", "llvm-ar"] {
        std::fs::write(host.join(name), b"").unwrap();
    }
    let distribution = jai_base::CompilerDistribution::installed(&home).unwrap();
    let bin = distribution.bin_directory().unwrap();
    let linker = LldLinker::select_tools(Some(&distribution), None, None, None, &[host]);
    let object = root.join("input.o");
    std::fs::write(&object, b"object").unwrap();
    for (target, output_kind, name) in [
        (
            jai_semantic_model::Target::LinuxX64,
            OutputKind::Relocatable,
            CompilerDistribution::LLD_FILENAME,
        ),
        (
            jai_semantic_model::Target::Wasm64,
            OutputKind::Relocatable,
            CompilerDistribution::LLD_FILENAME,
        ),
        (
            jai_semantic_model::Target::LinuxX64,
            OutputKind::StaticArchive,
            CompilerDistribution::LLVM_AR_FILENAME,
        ),
    ] {
        let mut plan = LinkPlan::new(
            output_kind,
            root.join("output"),
            jai_semantic_model::FrozenTarget::of(target),
        );
        plan.objects.push(object.clone());
        let error = linker.link(&plan).unwrap_err();
        assert!(
            matches!(error.primary(), LinkError::ToolNotFound { tool, searched, source: ToolSearchSource::Distribution } if tool == name && searched == &vec![bin.join(name)]),
            "{error:?}"
        );
    }
    let explicit_lld = root.join("custom-ld");
    let explicit_archive = root.join("custom-ar");
    std::fs::write(&explicit_lld, b"").unwrap();
    std::fs::write(&explicit_archive, b"").unwrap();
    let explicit = LldLinker::select_tools(
        Some(&distribution),
        None,
        Some(explicit_lld.clone().into_os_string()),
        Some(explicit_archive.clone().into_os_string()),
        &[],
    );
    assert_eq!(explicit.executable(), explicit_lld);
    assert_eq!(explicit.archive_executable(), explicit_archive);
}

#[cfg(unix)]
#[test]
fn installed_linker_keeps_flavor_outside_response_file() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("installed-link-flavor");
    let home = root.join("home");
    let bin = home.join("bin");
    let preload = home.join("modules/Preload");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&preload).unwrap();
    std::fs::write(preload.join("module.jai"), b"").unwrap();
    let capture = root.join("arguments");
    let output = root.join("out.o");
    let script = bin.join(CompilerDistribution::LLD_FILENAME);
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$0\" \"$@\" > '{}'\n: > '{}'\n",
            capture.display(),
            output.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let distribution = jai_base::CompilerDistribution::installed(&home).unwrap();
    // Installed discovery uses the canonical home (e.g. /private/var on
    // macOS). An explicit tool path below must retain its spelling.
    let script = script.canonicalize().unwrap();
    let installed = LldLinker::select_tools(Some(&distribution), None, None, None, &[]);
    let dedicated = root.join("explicit-ld");
    std::fs::copy(&script, &dedicated).unwrap();
    let overridden = LldLinker::select_tools(
        Some(&distribution),
        Some(dedicated.clone()),
        Some(root.join("missing/env-ld").into_os_string()),
        None,
        &[],
    );
    for (linker, target, executable, prefix) in [
        (
            &installed,
            jai_semantic_model::Target::LinuxX64,
            &script,
            "-flavor\ngnu\n@",
        ),
        (
            &installed,
            jai_semantic_model::Target::Wasm64,
            &script,
            "-flavor\nwasm\n@",
        ),
        (
            &overridden,
            jai_semantic_model::Target::LinuxX64,
            &dedicated,
            "@",
        ),
        (
            &overridden,
            jai_semantic_model::Target::Wasm64,
            &script,
            "-flavor\nwasm\n@",
        ),
    ] {
        let mut plan = LinkPlan::new(
            OutputKind::Relocatable,
            &output,
            jai_semantic_model::FrozenTarget::of(target),
        );
        plan.raw_args.push(
            "x".repeat(crate::invocation::RESPONSE_FILE_THRESHOLD)
                .into(),
        );
        plan.objects.push(root.join("input.o"));
        linker.link(&plan).unwrap();
        let actual = std::fs::read_to_string(&capture).unwrap();
        let (invoked, arguments) = actual.split_once('\n').unwrap();
        assert_eq!(std::path::Path::new(invoked), executable.as_path());
        assert!(arguments.starts_with(prefix), "{actual}");
    }
}

#[test]
fn system_discovery_prefers_overrides_then_path() {
    let root = jai_test_support::TestRoot::new("link-discovery");
    let environment = root.join("environment");
    let path = root.join("path");
    std::fs::create_dir_all(&environment).unwrap();
    std::fs::create_dir_all(&path).unwrap();
    let environment_lld = environment.join("ld.lld");
    let environment_archive = environment.join("llvm-ar");
    let path_lld = path.join("ld.lld");
    let path_archive = path.join("llvm-ar");
    for file in [
        &environment_lld,
        &environment_archive,
        &path_lld,
        &path_archive,
    ] {
        std::fs::write(file, b"").unwrap();
    }

    let linker = LldLinker::select_tools(
        None,
        None,
        Some(environment_lld.clone().into_os_string()),
        Some(environment_archive.clone().into_os_string()),
        std::slice::from_ref(&path),
    );
    assert_eq!(linker.executable(), environment_lld);
    assert_eq!(linker.archive_executable(), environment_archive);

    let linker = LldLinker::select_tools(None, None, None, None, std::slice::from_ref(&path));
    assert_eq!(linker.executable(), path_lld);
    assert_eq!(linker.archive_executable(), path_archive);
}

#[test]
fn command_name_overrides_resolve_only_the_named_tool_from_path() {
    let root = jai_test_support::TestRoot::new("link-command-override");
    let path = root.join("path");
    std::fs::create_dir_all(&path).unwrap();
    let lld = path.join("custom-linker");
    let archive = path.join("custom-archiver");
    std::fs::write(&lld, b"").unwrap();
    std::fs::write(&archive, b"").unwrap();

    let linker = LldLinker::select_tools(
        None,
        None,
        Some(OsString::from("custom-linker")),
        Some(OsString::from("custom-archiver")),
        std::slice::from_ref(&path),
    );
    assert_eq!(linker.executable(), lld);
    assert_eq!(linker.archive_executable(), archive);
}

#[cfg(unix)]
#[test]
fn discovery_reports_a_lookup_failure_instead_of_skipping_it() {
    use std::os::unix::fs::symlink;

    let root = jai_test_support::TestRoot::new("link-discovery-metadata-error");
    let first = root.join("first");
    let second = root.join("second");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();
    symlink("ld.lld", first.join("ld.lld")).unwrap();
    std::fs::write(second.join("ld.lld"), b"").unwrap();
    let error = crate::tool_resolution::ToolResolution::discover("ld.lld", "PATH", None, &[
        first.clone(),
        second,
    ])
    .resolve()
    .expect_err("a failed lookup must not select a later tool");
    assert!(matches!(
        error,
        LinkError::Driver { operation: "inspect file", message }
            if message.contains(&first.join("ld.lld").display().to_string())
    ));
}

#[cfg(unix)]
#[test]
fn system_override_tools_execute_the_selected_linker_and_archiver() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("link-override-execution");
    let tools = root.join("tools");
    std::fs::create_dir_all(&tools).unwrap();
    let linker_path = tools.join("selected-ld.lld");
    let archiver_path = tools.join("selected-llvm-ar");
    let linker_marker = root.join("linker-ran");
    let archiver_marker = root.join("archiver-ran");
    for (path, contents) in [
        (
            &linker_path,
            format!(
                "#!/bin/sh\nprintf invoked > '{}'\nprevious=\nfor argument in \"$@\"; do\n  if [ \"$previous\" = -o ]; then : > \"$argument\"; exit 0; fi\n  previous=$argument\ndone\nexit 2\n",
                linker_marker.display()
            ),
        ),
        (
            &archiver_path,
            format!(
                "#!/bin/sh\nprintf invoked > '{}'\n: > \"$2\"\n",
                archiver_marker.display()
            ),
        ),
    ] {
        std::fs::write(path, contents).unwrap();
        let mut permissions = std::fs::metadata(path).unwrap().permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(path, permissions).unwrap();
    }

    let object = root.join("object.o");
    std::fs::write(&object, b"object").unwrap();
    let linker = LldLinker::select_tools(
        None,
        None,
        Some(linker_path.clone().into_os_string()),
        Some(archiver_path.clone().into_os_string()),
        &[],
    );

    let archive_output = root.join("output.a");
    let mut archive = LinkPlan::new(
        OutputKind::StaticArchive,
        &archive_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    archive.objects.push(object.clone());
    linker.link(&archive).unwrap();

    let object_output = root.join("output.o");
    let mut relocatable = LinkPlan::new(
        OutputKind::Relocatable,
        &object_output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    relocatable.objects.push(object);
    linker.link(&relocatable).unwrap();

    assert_eq!(linker.archive_executable(), archiver_path);
    assert_eq!(linker.executable(), linker_path);
    assert!(archiver_marker.is_file());
    assert!(linker_marker.is_file());
    assert!(archive_output.is_file());
    assert!(object_output.is_file());
}

#[test]
fn missing_override_does_not_fall_through_to_path() {
    let root = jai_test_support::TestRoot::new("link-missing-override");
    let path = root.join("path");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("ld.lld"), b"").unwrap();
    std::fs::write(path.join("llvm-ar"), b"").unwrap();
    let override_path = root.join("missing/selected-ld.lld");

    let linker = LldLinker::select_tools(
        None,
        None,
        Some(override_path.clone().into_os_string()),
        None,
        std::slice::from_ref(&path),
    );
    let mut plan = LinkPlan::new(
        OutputKind::Relocatable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(root.join("object.o"));
    let error = linker.link(&plan).unwrap_err();
    assert!(
        matches!(error, LinkError::ToolNotFound { ref tool, ref searched, source: ToolSearchSource::EnvironmentOverride { variable: "JAI_LLD", ref command } }
            if tool == "ld.lld" && command == &override_path && searched == &override_candidates(&override_path)),
        "{error:?}"
    );
    assert!(error.message().contains(&format!("{override_path:?}")));

    let archive_override = root.join("missing/selected-llvm-ar");
    let archive_linker = LldLinker::select_tools(
        None,
        None,
        None,
        Some(archive_override.clone().into_os_string()),
        std::slice::from_ref(&path),
    );
    let object = root.join("object.o");
    std::fs::write(&object, b"object").unwrap();
    let mut archive = LinkPlan::new(
        OutputKind::StaticArchive,
        root.join("output.a"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    archive.objects.push(object);
    let error = archive_linker.link(&archive).unwrap_err();
    assert!(
        matches!(error, LinkError::ToolNotFound { ref tool, ref searched, source: ToolSearchSource::EnvironmentOverride { variable: "JAI_LLVM_AR", ref command } }
            if tool == "llvm-ar" && command == &archive_override && searched == &override_candidates(&archive_override)),
        "{error:?}"
    );
    assert!(error.message().contains(&format!("{archive_override:?}")));
}

#[test]
fn missing_default_tool_reports_path_candidates() {
    let root = jai_test_support::TestRoot::new("link-missing-tool");
    let path = root.join("empty-path");
    std::fs::create_dir_all(&path).unwrap();
    let linker = LldLinker::select_tools(None, None, None, None, std::slice::from_ref(&path));
    let mut plan = LinkPlan::new(
        OutputKind::Relocatable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(root.join("object.o"));
    let error = linker.link(&plan).unwrap_err();
    assert!(
        matches!(error, LinkError::ToolNotFound { ref tool, ref searched, source: ToolSearchSource::Host }
            if tool == "ld.lld" && searched.first() == Some(&path.join(if cfg!(windows) { "ld.lld.exe" } else { "ld.lld" })) && searched.contains(&path.join("ld.lld-18"))),
        "{error:?}"
    );
}

#[test]
fn empty_search_reports_the_requested_command_but_no_candidates() {
    use jai_base::DiagnosticArgument;

    let mut discover = crate::tool_resolution::llvm_discovery(&[]);
    for (override_name, requested, description) in [
        (None, "ld.lld", "linker tool `ld.lld`"),
        (
            Some("selected-linker".into()),
            "selected-linker",
            "linker tool \"selected-linker\" selected by `JAI_LLD`",
        ),
    ] {
        let selection = discover("ld.lld", "JAI_LLD", override_name);
        assert_eq!(selection.display_path(), Path::new(requested));
        let error = selection.resolve().unwrap_err();
        assert!(
            matches!(error, LinkError::ToolNotFound { ref searched, .. } if searched.is_empty())
        );
        assert_eq!(
            error.message(),
            format!("{description} was not found; no candidate paths were searched")
        );
        assert_eq!(error.arguments(), vec![
            DiagnosticArgument::operation("ld.lld"),
            DiagnosticArgument::count(0)
        ]);
    }
}

#[test]
#[cfg(unix)]
fn linker_discovers_versioned_ubuntu_tools_and_config_bindir() {
    use std::os::unix::fs::PermissionsExt;
    let root = jai_test_support::TestRoot::new("llvm-versioned");
    let path = root.join("bin");
    let llvm = root.join("llvm tools");
    std::fs::create_dir(&path).unwrap();
    std::fs::create_dir(&llvm).unwrap();
    for name in ["ld.lld-18", "ld.lld-23", "llvm-ar-18"] {
        std::fs::write(path.join(name), b"").unwrap();
    }
    std::fs::write(llvm.join("wasm-ld"), b"").unwrap();
    let config = path.join("llvm-config-20");
    std::fs::write(
        &config,
        r#"#!/bin/sh
test "$1" = --bindir && echo "${0%/*}/../llvm tools"
"#,
    )
    .unwrap();
    std::fs::set_permissions(config, std::fs::Permissions::from_mode(0o755)).unwrap();
    let linker = LldLinker::select_tools(None, None, None, None, std::slice::from_ref(&path));
    assert_eq!(linker.executable(), path.join("ld.lld-23"));
    assert_eq!(linker.archive_executable(), path.join("llvm-ar-18"));
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output.wasm"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
    );
    plan.objects.push(root.join("wasm.o"));
    assert_eq!(
        linker
            .prepare(&plan)
            .unwrap()
            .executable()
            .canonicalize()
            .unwrap(),
        llvm.join("wasm-ld").canonicalize().unwrap()
    );
}

#[test]
#[cfg(unix)]
fn bare_llvm_config_is_a_shared_last_resort_on_the_captured_path() {
    use std::os::unix::fs::PermissionsExt;

    let root = jai_test_support::TestRoot::new("llvm-bare-config");
    let path = root.join("bin");
    let tools = path.join("llvm tools");
    std::fs::create_dir_all(&tools).unwrap();
    for tool in ["ld.lld", "wasm-ld", "llvm-ar"] {
        std::fs::write(tools.join(tool), []).unwrap();
    }
    std::fs::write(path.join("ld.lld-18"), []).unwrap();
    let config = path.join("llvm-config");
    std::fs::write(
        &config,
        r#"#!/bin/sh
printf '%s\n' "$1" >> "$0.calls"
echo "${0%/*}/llvm tools"
"#,
    )
    .unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut discover = crate::tool_resolution::llvm_discovery(std::slice::from_ref(&path));
    assert_eq!(
        discover("ld.lld", "PATH", None).resolve().unwrap(),
        path.join("ld.lld-18")
    );
    assert!(!path.join("llvm-config.calls").exists());
    for tool in ["wasm-ld", "llvm-ar"] {
        assert_eq!(
            discover(tool, "PATH", None).resolve().unwrap(),
            tools.join(tool)
        );
    }
    assert_eq!(
        std::fs::read_to_string(path.join("llvm-config.calls")).unwrap(),
        "--bindir\n"
    );
}

#[test]
fn darwin_uses_multicall_or_dedicated_driver_but_never_a_gnu_override() {
    let root = jai_test_support::TestRoot::new("darwin-tool-selection");
    let bin = root.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let path = std::slice::from_ref(&bin);
    let darwin = bin.join("ld64.lld");
    let gnu = bin.join("ld.lld");
    let custom = bin.join("custom-gnu");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("out"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::MacosX64),
    );
    plan.objects.push(root.join("input.o"));
    std::fs::write(&darwin, b"").unwrap();
    let fallback = LldLinker::select_tools(None, None, None, None, path);
    assert_eq!(fallback.prepare(&plan).unwrap().executable(), darwin);
    std::fs::write(&gnu, b"").unwrap();
    let automatic = LldLinker::select_tools(None, None, None, None, path);
    assert_eq!(automatic.prepare(&plan).unwrap().executable(), gnu);
    std::fs::write(&custom, b"").unwrap();
    let explicit = LldLinker::select_tools(
        None,
        None,
        Some(custom.clone().into_os_string()),
        None,
        path,
    );
    assert_eq!(explicit.executable(), custom);
    assert_eq!(explicit.prepare(&plan).unwrap().executable(), gnu);
}

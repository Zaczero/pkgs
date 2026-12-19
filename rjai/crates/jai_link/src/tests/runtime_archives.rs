//! Which compiler archives a link pulls in, where they are found, and
//! their place in the link command.

use super::*;

const WRITER: &str = "void __jai_write_bytes(void) {}";

#[cfg(unix)]
fn recording_host_linker(root: &Path, capture: &Path, output: &Path) -> LldLinker {
    #[cfg(target_os = "linux")]
    let image = {
        let image = root.join("image");
        synthetic_elf(&image, 1);
        image
    };
    #[cfg(target_os = "macos")]
    let image = std::env::current_exe().unwrap();
    let script = recording_linker(root, capture, &image, output);
    // An explicit GNU override deliberately does not affect the Darwin driver.
    std::fs::rename(script, root.join("ld.lld")).unwrap();
    LldLinker::select_tools(None, None, None, None, &[root.to_owned()])
}

#[test]
fn archive_triggers_follow_runtime_and_foreign_symbol_ownership() {
    let root = jai_test_support::TestRoot::new("link-symbol-ownership");
    let archives = development_archives(&root, WRITER, "");
    let linker = LldLinker::new("ld.lld").with_development_archives(archives.clone());
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );

    plan.objects = vec![reference(&root, Target::HOST, "jai_runtime_hosted_argc")];
    let runtime = linker.runtime_link_inputs(&plan).unwrap();
    assert_eq!(runtime.archives, std::slice::from_ref(&archives.runtime));
    let expected: &[&str] = match Target::HOST {
        Target::LinuxX64 | Target::LinuxArm64 => &["m", "dl", "pthread"],
        Target::WindowsX64 | Target::WindowsArm64 => &["psapi", "shell32", "user32", "advapi32"],
        Target::MacosX64 | Target::MacosArm64 => &[],
        Target::Wasm64 => unreachable!(),
    };
    assert_eq!(runtime.libraries, expected);
    assert!(runtime.links_shared_libc());

    plan.objects = vec![reference(&root, Target::HOST, "jai_runtime_push_context")];
    let startup_hook = linker.runtime_link_inputs(&plan).unwrap();
    assert!(startup_hook.archives.is_empty());
    assert!(startup_hook.libraries.is_empty());

    plan.objects = vec![reference(
        &root,
        Target::HOST,
        "__jai_test_foreign_abi_pair_sum",
    )];
    let test_fixture = linker.runtime_link_inputs(&plan).unwrap();
    assert!(
        test_fixture.archives.is_empty(),
        "test-only fixture unexpectedly selected the product archive"
    );

    plan.objects = vec![reference(&root, Target::HOST, "__jai_write_bytes")];
    let foreign = linker.runtime_link_inputs(&plan).unwrap();
    assert_eq!(
        foreign.archives,
        std::slice::from_ref(&archives.foreign_support)
    );
    assert!(foreign.libraries.is_empty());
}

#[test]
fn runtime_archive_identity_retains_read_and_decode_failures() {
    let root = jai_test_support::TestRoot::new("link-runtime-identity-errors");
    let archives = development_archives(&root, "", "");
    let linker = LldLinker::new("unused").with_development_archives(archives.clone());
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects = vec![reference(&root, Target::HOST, "jai_runtime_hosted_argc")];

    let good = std::fs::read(&archives.runtime).unwrap();
    // Real host index: corrupt only the size, truncate its payload, or corrupt
    // the indexed identity while preserving all archive framing.
    let mut invalid_size = good.clone();
    invalid_size
        [object::archive::MAGIC.len() + std::mem::offset_of!(object::archive::Header, size)] = b'x';
    let mut invalid_identity = good.clone();
    let start = good
        .windows(ASSEMBLED_RUNTIME_IDENTITY.len())
        .position(|bytes| bytes == ASSEMBLED_RUNTIME_IDENTITY.as_bytes())
        .unwrap();
    invalid_identity[start] = b'z';
    // COFF has two linker members; both carry the indexed spelling.
    if cfg!(windows) {
        let second = good[start + 1..]
            .windows(ASSEMBLED_RUNTIME_IDENTITY.len())
            .position(|bytes| bytes == ASSEMBLED_RUNTIME_IDENTITY.as_bytes())
            .unwrap();
        invalid_identity[start + 1 + second] = b'z';
    }
    for (bytes, kind) in [
        (b"!<arch>".to_vec(), std::io::ErrorKind::UnexpectedEof),
        (b"bad magic".to_vec(), std::io::ErrorKind::InvalidData),
        (invalid_size, std::io::ErrorKind::InvalidData),
        (good[..start].to_vec(), std::io::ErrorKind::UnexpectedEof),
        (invalid_identity, std::io::ErrorKind::InvalidData),
    ] {
        std::fs::write(&archives.runtime, bytes).unwrap();
        let error = linker.runtime_link_inputs(&plan).unwrap_err();
        assert!(
            matches!(
                error,
                LinkError::RuntimeArchiveRead { ref archive, kind: actual, ref message, .. }
                    if archive == &archives.runtime && actual == kind && !message.is_empty()
            ),
            "unexpected archive failure: {error:?}"
        );
    }
}

#[test]
fn runtime_identity_requires_an_entire_indexed_symbol() {
    let root = jai_test_support::TestRoot::new("runtime-identity-symbol");
    let symbol = format!("jai_runtime_archive_identity_{ASSEMBLED_RUNTIME_IDENTITY}");
    let definition = |name| format!("void {name}(void) {{}}");
    let no_index = unindexed_archive(&root, "noindex", &definition(symbol.clone()));
    let not_an_identity =
        indexed_archive(&root, "unrelated", &definition(format!("other_{symbol}")));
    let mut archives = development_archives(&root, "", "");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects = vec![reference(&root, Target::HOST, "jai_runtime_hosted_argc")];
    for archive in [no_index, not_an_identity] {
        archives.runtime = archive;
        let linker = LldLinker::new("unused").with_development_archives(archives.clone());
        assert!(matches!(
            linker.runtime_link_inputs(&plan),
            Err(LinkError::RuntimeArchiveIdentity { actual: None, .. })
        ));
    }
}

#[test]
fn matching_archive_identity_still_requires_exactly_one_source_marker() {
    let root = jai_test_support::TestRoot::new("runtime-source-symbol");
    let mut archives = development_archives(&root, "", "");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(Target::HOST),
    );
    plan.objects = vec![reference(&root, Target::HOST, "jai_runtime_hosted_argc")];
    let full = format!("void jai_runtime_archive_identity_{ASSEMBLED_RUNTIME_IDENTITY}(void) {{}}");
    archives.runtime = indexed_archive(&root, "legacy", &full);
    let linker = LldLinker::new("unused").with_development_archives(archives.clone());
    assert!(matches!(
        linker.runtime_link_inputs(&plan),
        Err(LinkError::RuntimeSourceIdentity { actual: None, .. })
    ));
    let other = "b".repeat(64);
    archives.runtime = indexed_archive(
        &root,
        "duplicate",
        &format!(
            "{full}\nvoid jai_runtime_source_identity_{ASSEMBLED_SOURCE_IDENTITY}(void) {{}}\nvoid jai_runtime_source_identity_{other}(void) {{}}"
        ),
    );
    let linker = LldLinker::new("unused").with_development_archives(archives);
    assert!(
        matches!(linker.runtime_link_inputs(&plan), Err(LinkError::RuntimeArchiveRead {kind: std::io::ErrorKind::InvalidData, message, ..}) if message.contains("multiple runtime source identities"))
    );
}

#[test]
fn non_host_target_runtime_demands_fail_without_searching_host_archives() {
    let root = jai_test_support::TestRoot::new("link-target-runtime-receipt");
    let archives = development_archives(&root, WRITER, "");
    let linker = LldLinker::new("unused").with_development_archives(archives);
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    for (symbol, kind) in [
        ("jai_runtime_hosted_argc", "runtime"),
        ("__jai_write_bytes", "foreign-support"),
    ] {
        let mut plan = LinkPlan::new(
            OutputKind::Executable,
            root.join("module.wasm"),
            target.clone(),
        );
        plan.objects.push(reference(&root, Target::Wasm64, symbol));
        assert!(matches!(
            linker.runtime_link_inputs(&plan),
            Err(LinkError::MissingTargetArchive { target: jai_semantic_model::Target::Wasm64, kind: missing })
                if missing == kind
        ));
    }
}

#[test]
fn windows_custom_link_never_relabels_host_archives_as_target_receipts() {
    let root = jai_test_support::TestRoot::new("link-windows-runtime-receipt");
    let host_archives = development_archives(&root, WRITER, "");
    let linker = LldLinker::new("unused").with_development_archives(host_archives);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("kernel.exe"),
        jai_semantic_model::FrozenTarget::resolve(
            jai_semantic_model::Target::WindowsX64,
            None,
            jai_semantic_model::TargetDelivery::CustomLink,
        )
        .unwrap(),
    );
    plan.objects
        .push(reference(&root, Target::WindowsX64, "__jai_write_bytes"));

    assert!(matches!(
        linker.runtime_link_inputs(&plan),
        Err(LinkError::MissingTargetArchive {
            target: jai_semantic_model::Target::WindowsX64,
            kind: "foreign-support",
        })
    ));
}

#[test]
fn relocatable_objects_leave_target_runtime_dependencies_for_the_consumer() {
    let root = jai_test_support::TestRoot::new("link-object-runtime-dependencies");
    let linker = LldLinker::new("unused");
    let mut plan = LinkPlan::new(
        OutputKind::Relocatable,
        root.join("kernel.obj"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64),
    );
    plan.objects = vec![
        reference(&root, Target::WindowsX64, "__jai_write_bytes"),
        reference(&root, Target::WindowsX64, "jai_runtime_hosted_argc"),
        reference(&root, Target::WindowsX64, "__divti3"),
    ];
    let inputs = linker.runtime_link_inputs(&plan).unwrap();
    assert!(inputs.archives.is_empty());
    assert!(inputs.libraries.is_empty());
    assert!(!inputs.links_shared_libc());
}

#[test]
fn foreign_archive_exports_are_discovered_without_an_index() {
    let root = jai_test_support::TestRoot::new("link-foreign-support-no-index");
    let mut archives = development_archives(&root, "", "");
    archives.foreign_support = unindexed_archive(
        &root,
        "foreign_support_no_index",
        "void optional_export(void) {} void __jai_write_bytes(void) {}",
    );
    let linker = LldLinker::new("ld.lld").with_development_archives(archives.clone());
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    // A mandatory writer alone would select the archive without scanning it.
    for symbol in ["__jai_write_bytes", "optional_export"] {
        plan.objects = vec![reference(&root, Target::HOST, symbol)];
        assert_eq!(
            linker.runtime_link_inputs(&plan).unwrap().archives,
            std::slice::from_ref(&archives.foreign_support)
        );
    }
}

#[test]
fn required_foreign_archive_is_selected_when_its_writer_is_missing() {
    let root = jai_test_support::TestRoot::new("link-missing-foreign-writer");
    let archives = development_archives(&root, "", "");
    let linker = LldLinker::new("unused").with_development_archives(archives.clone());
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects = vec![reference(&root, Target::HOST, "__jai_write_bytes")];

    assert_eq!(linker.runtime_link_inputs(&plan).unwrap().archives, [
        archives.foreign_support
    ]);
}

#[test]
fn malformed_unused_foreign_archive_does_not_block_unrelated_links() {
    let root = jai_test_support::TestRoot::new("link-malformed-unused-foreign-support");
    let archives = development_archives(&root, "", "");
    std::fs::write(&archives.foreign_support, b"not an archive").unwrap();
    let linker = LldLinker::new("ld.lld").with_development_archives(archives);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects = vec![reference(&root, Target::HOST, "unrelated_external")];

    assert!(
        linker
            .runtime_link_inputs(&plan)
            .unwrap()
            .archives
            .is_empty(),
        "an unused foreign-support archive changed link inputs"
    );
}

#[test]
#[cfg(unix)]
fn foreign_support_links_without_the_runtime_archive() {
    let root = jai_test_support::TestRoot::new("link-foreign-support");
    let object = reference(&root, Target::HOST, "__jai_write_bytes");
    let startup_object = compile_fixture(
        &root,
        Target::HOST,
        "startup",
        "extern void probe(void); __attribute__((noreturn)) void _start(void) { probe(); __builtin_unreachable(); }\n",
    );
    let executable = root.join("probe");
    let archives = development_archives(&root, WRITER, "");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects.push(object);
    let mut startup = StartupPlan::new("_start");
    startup.objects.push(startup_object);
    plan.startup = Some(startup);

    let capture = root.join("argv");
    recording_host_linker(&root, &capture, &executable)
        .with_development_archives(archives.clone())
        .link(&plan)
        .unwrap();
    let invocations = recorded_invocations(&capture);
    let [arguments] = invocations.as_slice() else {
        panic!("expected one link invocation: {invocations:?}");
    };
    let position = |path: &Path| {
        arguments
            .iter()
            .position(|argument| Path::new(argument) == path)
    };
    assert!(
        position(&archives.foreign_support).is_some(),
        "foreign archive missing from the link: {arguments:?}"
    );
    assert!(
        position(&archives.runtime).is_none(),
        "the output writer needs no runtime archive: {arguments:?}"
    );
    assert!(
        named_libraries(arguments).is_empty(),
        "the output writer needs no system libraries: {arguments:?}"
    );

    #[cfg(target_os = "macos")]
    assert_eq!(
        arguments
            .iter()
            .map(String::as_str)
            .filter(|arg| arg.starts_with("-l"))
            .collect::<Vec<_>>(),
        ["-lSystem"]
    );
    std::fs::remove_file(&executable).unwrap();
    required_linker()
        .with_development_archives(archives)
        .link(&plan)
        .unwrap_or_else(|error| panic!("runtime-free foreign-support link failed: {error:?}"));
    assert!(executable.is_file());
}

#[test]
fn missing_development_archive_does_not_fall_through_to_installed_archives() {
    let root = jai_test_support::TestRoot::new("link-missing-development-archive");
    std::fs::create_dir_all(root.join("lib/jai")).unwrap();
    for name in [
        archive_name("jai_runtime"),
        archive_name("jai_foreign_support"),
        archive_name("jai_i128_builtins"),
    ] {
        std::fs::write(root.join("lib/jai").join(name), b"installed").unwrap();
    }
    let development = root.join("development");
    let archives = DevelopmentArchives {
        runtime: development.join(archive_name("jai_runtime")),
        runtime_identity: ASSEMBLED_IDENTITY,
        foreign_support: development.join(archive_name("jai_foreign_support")),
        i128_builtins: development.join(archive_name("jai_i128_builtins")),
    };
    let linker = LldLinker::new("unused").with_development_archives(archives.clone());
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );

    for (symbol, expected_kind, expected_path) in [
        ("jai_runtime_hosted_argc", "runtime", archives.runtime),
        (
            "__jai_write_bytes",
            "foreign-support",
            archives.foreign_support,
        ),
        ("__divti3", "i128-builtins", archives.i128_builtins),
    ] {
        plan.objects = vec![reference(&root, Target::HOST, symbol)];
        let result = linker
            .runtime_link_inputs(&plan)
            .map(|inputs| inputs.archives);
        assert!(
            matches!(result, Err(LinkError::MissingArchive { kind, ref searched, layout: Some(jai_base::DistributionLayout::Development) }) if kind == expected_kind && searched == &vec![expected_path.clone()]),
            "{expected_kind}: {result:?}"
        );
    }
}

#[test]
fn installed_distribution_uses_exact_archive_owner() {
    let root = jai_test_support::TestRoot::new("link-installed-root");
    std::fs::create_dir_all(root.join("bin")).unwrap();
    std::fs::create_dir_all(root.join("modules")).unwrap();
    std::fs::create_dir_all(root.join("modules/Preload")).unwrap();
    std::fs::write(root.join("modules/Preload/module.jai"), b"").unwrap();
    std::fs::create_dir_all(root.join("lib/jai")).unwrap();
    std::fs::create_dir_all(root.join("lib")).unwrap();
    let bundled_runtime = root.join("lib/jai").join(archive_name("jai_runtime"));
    let generic_runtime = root.join("lib").join(archive_name("jai_runtime"));
    // A different producer profile has a different full archive identity;
    // installed runtime compatibility depends only on the source marker.
    let profile = "b".repeat(64);
    assert_ne!(profile, ASSEMBLED_RUNTIME_IDENTITY);
    assert_eq!(
        indexed_archive(
            &root.join("lib/jai"),
            "jai_runtime",
            &format!(
                "void jai_runtime_archive_identity_{profile}(void) {{}}\nvoid jai_runtime_source_identity_{ASSEMBLED_SOURCE_IDENTITY}(void) {{}}"
            )
        ),
        bundled_runtime
    );
    std::fs::write(&generic_runtime, b"generic").unwrap();
    let generic_foreign = indexed_archive(&root.join("lib"), "jai_foreign_support", WRITER);
    let bundled_foreign = root
        .join("lib/jai")
        .join(archive_name("jai_foreign_support"));
    assert_eq!(
        indexed_archive(&root.join("lib/jai"), "jai_foreign_support", WRITER,),
        bundled_foreign
    );

    let distribution = jai_base::CompilerDistribution::installed(root.path()).unwrap();
    let development = development_archives(&root, "", "");
    let linker = LldLinker::new("unused").with_distribution_archives(&distribution, development);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects = vec![
        reference(&root, Target::HOST, "__jai_write_bytes"),
        reference(&root, Target::HOST, "jai_runtime_hosted_argc"),
    ];
    assert_eq!(linker.runtime_link_inputs(&plan).unwrap().archives, [
        bundled_foreign.canonicalize().unwrap(),
        bundled_runtime.canonicalize().unwrap()
    ]);
    assert_ne!(linker.runtime_link_inputs(&plan).unwrap().archives, [
        generic_foreign.canonicalize().unwrap(),
        generic_runtime.canonicalize().unwrap()
    ]);
}

#[test]
fn missing_installed_archive_does_not_fall_through_to_generic_library_directory() {
    let root = jai_test_support::TestRoot::new("link-missing-installed-archive");
    std::fs::create_dir_all(root.join("bin")).unwrap();
    std::fs::create_dir_all(root.join("modules/Preload")).unwrap();
    std::fs::write(root.join("modules/Preload/module.jai"), b"").unwrap();
    std::fs::create_dir_all(root.join("lib")).unwrap();
    let generic_foreign = indexed_archive(&root.join("lib"), "jai_foreign_support", WRITER);
    let distribution = jai_base::CompilerDistribution::installed(root.path()).unwrap();
    let development = development_archives(&root, "", "");
    let linker = LldLinker::new("unused").with_distribution_archives(&distribution, development);
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        root.join("output"),
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.objects = vec![reference(&root, Target::HOST, "__jai_write_bytes")];

    let error = match linker.runtime_link_inputs(&plan) {
        Err(error) => error,
        Ok(_) => panic!(
            "missing staged archive fell through to {}",
            generic_foreign.display()
        ),
    };
    let expected = root
        .path()
        .canonicalize()
        .unwrap()
        .join("lib")
        .join("jai")
        .join(archive_name("jai_foreign_support"));
    assert!(
        matches!(error, LinkError::MissingArchive { kind: "foreign-support", ref searched, layout: Some(jai_base::DistributionLayout::Installed) }
            if searched == &vec![expected.clone()]),
        "{error:?}"
    );
    assert!(error.message().contains(expected.to_str().unwrap()));
    assert!(generic_foreign.is_file());
}

#[test]
#[cfg(unix)]
fn runtime_archives_follow_plan_archives_and_precede_plan_libraries() {
    let root = jai_test_support::TestRoot::new("link-archive-slot");
    let archives = development_archives(&root, "", "");
    let capture = root.join("argv");
    let output = root.join("output");
    let object = reference(&root, Target::HOST, "jai_runtime_hosted_argc");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
    );
    plan.raw_args.push("-lcaller".into());
    plan.objects.push(object.clone());
    plan.archive_inputs.push("libprivate.a".into());
    plan.libraries.push("planned".into());
    plan.startup = Some(StartupPlan::new("_start"));
    let linker =
        recording_host_linker(&root, &capture, &output).with_development_archives(archives.clone());
    let prepared = linker.prepare(&plan).unwrap();
    assert_eq!(
        prepared.runtime_inputs().archives,
        std::slice::from_ref(&archives.runtime)
    );
    // The recording linker does not consume object bytes. If execution repeats
    // discovery, the runtime archive will now disappear from its command.
    std::fs::remove_file(&object).unwrap();
    prepared.link_with_control(LinkControl::default()).unwrap();
    let invocations = recorded_invocations(&capture);
    let [arguments] = invocations.as_slice() else {
        panic!("expected one link invocation: {invocations:?}");
    };
    let position = |wanted: &Path| {
        arguments
            .iter()
            .position(|argument| Path::new(argument) == wanted)
            .unwrap_or_else(|| panic!("{} missing from {arguments:?}", wanted.display()))
    };
    let object = position(&object);
    let private = position(Path::new("libprivate.a"));
    let runtime = position(&archives.runtime);
    let planned = position(Path::new(if cfg!(target_os = "macos") {
        "-lplanned"
    } else {
        "planned"
    }));
    assert!(
        object < private && private < runtime && runtime < planned,
        "{arguments:?}"
    );
}

#[test]
#[cfg(target_os = "linux")]
fn hosted_link_only_requires_libm_for_an_actual_reference() {
    let root = jai_test_support::TestRoot::new("link-runtime-optional");
    let archives = development_archives(&root, "", "void jai_runtime_hosted_argc(void) {}");
    let linker = required_linker().with_development_archives(archives);
    for (name, expression) in [("plain", "0"), ("math", "(int)sin(argc)")] {
        let mut plan = LinkPlan::new(
            OutputKind::Executable,
            root.join(name),
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST),
        );
        plan.startup = Some(StartupPlan::c_runtime());
        plan.objects.push(compile_fixture(&root, Target::HOST, name, &format!("extern void jai_runtime_hosted_argc(void); extern double sin(double); int main(int argc, char **argv) {{ jai_runtime_hosted_argc(); return {expression}; }}")));
        linker.link(&plan).unwrap();
        let output = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
            .arg("-d")
            .arg(&plan.output_path)
            .output()
            .unwrap();
        assert!(output.status.success());
        let dynamic = String::from_utf8_lossy(&output.stdout);
        assert_eq!(dynamic.contains("libm.so"), name == "math", "{dynamic}");
        assert!(
            !dynamic.contains("libdl.so") && !dynamic.contains("libpthread.so"),
            "{dynamic}"
        );
    }
}

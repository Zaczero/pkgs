//! Keep the SDK and the deployment target distinct even when cross-linking.

use jai_semantic_model::FrozenTarget;

use super::*;
use crate::StartupPlan;

#[test]
fn sdk_metadata_is_required_and_platform_specific() {
    let root = jai_test_support::TestRoot::new("sdk-settings");
    let sdk = root.join("mac SDK");
    std::fs::create_dir(&sdk).unwrap();
    let file = sdk.join("SDKSettings.json");
    let expected = std::fs::read(&file).unwrap_err();
    assert!(
        matches!(Sdk::read(sdk.clone()), Err(LinkError::Driver { message, .. }) if message.contains(&expected.to_string()))
    );
    for invalid in [
        r#"{"CanonicalName":"iphoneos15.0","Version":"15.0"}"#,
        r#"{"CanonicalName":"macosx15.0","Version":"15.0.1.1"}"#,
        r#"{"CanonicalName":"macosx15.0"}"#,
    ] {
        std::fs::write(&file, invalid).unwrap();
        assert!(Sdk::read(sdk.clone()).is_err());
    }
    std::fs::write(&file, r#"{"CanonicalName":"macosx15.0","Version":"15.0"}"#).unwrap();
    assert_eq!(Sdk::read(sdk).unwrap().version, "15.0");
}

#[test]
fn executable_uses_darwin_entry_and_ordered_native_inputs() {
    let sdk = Sdk {
        root: "Mac SDK".into(),
        version: "15.2".into(),
    };
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "program",
        FrozenTarget::resolve(
            Target::MacosX64,
            Some("x86_64-apple-macosx12.3.1"),
            jai_semantic_model::TargetDelivery::Hosted,
        )
        .unwrap(),
    );
    let mut startup = StartupPlan::new("_launch");
    startup.objects.push("start.o".into());
    plan.startup = Some(startup);
    plan.objects.push("file name.o".into());
    plan.archive_inputs.push("source.a".into());
    plan.libraries = ["c", "m", "libc", "libm", "System", "z", "Cocoa.framework"]
        .map(String::from)
        .into();
    let runtime = RuntimeLinkInputs {
        archives: vec!["runtime.a".into()],
        libraries: vec!["pthread".into(), "dl".into()],
        ..Default::default()
    };
    let args = render(&plan, &runtime, &sdk, &[]).unwrap();
    assert_eq!(
        args,
        [
            "-dead_strip",
            "-S",
            "-pie",
            "-e",
            "__launch",
            "-execute",
            "-arch",
            "x86_64",
            "-platform_version",
            "macos",
            "12.3.1",
            "15.2",
            "-syslibroot",
            "Mac SDK",
            "-o",
            "program",
            "start.o",
            "file name.o",
            "source.a",
            "runtime.a",
            "-lz",
            "-framework",
            "Cocoa",
            "-lSystem"
        ]
        .map(OsString::from)
    );
}

#[cfg(unix)]
#[test]
fn exact_library_uses_sdk_directory_not_host_file() {
    let root = jai_test_support::TestRoot::new("darwin-shadow");
    let sdk = Sdk {
        root: root.join("SDK"),
        version: "15.2".into(),
    };
    let host = std::path::absolute(root.join("host")).unwrap();
    let name = "libextra.a";
    let mirror = sdk.root.join(host.strip_prefix("/").unwrap());
    let raw = raw::RawOptions {
        no_standard_paths: true,
        ..Default::default()
    };
    let resolve = |dir: &PathBuf| {
        let paths = exact_search_paths(&raw, [std::slice::from_ref(dir), &[]], &sdk)?;
        system_file(name, &paths)
    };
    std::fs::create_dir(&host).unwrap();
    std::fs::write(host.join(name), []).unwrap();
    assert_eq!(resolve(&host).unwrap(), host.join(name));
    std::fs::create_dir_all(&mirror).unwrap();
    assert!(matches!(resolve(&host), Err(LinkError::Target(_))));
    std::fs::write(mirror.join(name), []).unwrap();
    assert_eq!(resolve(&host).unwrap(), mirror.join(name));
    let alias = root.join("alias");
    std::os::unix::fs::symlink(&host, &alias).unwrap();
    assert_eq!(resolve(&alias).unwrap(), alias.join(name));
    let cycle = root.join("cycle");
    std::os::unix::fs::symlink(&cycle, &cycle).unwrap();
    let expected = std::fs::metadata(&cycle).unwrap_err();
    assert!(
        matches!(resolve(&cycle), Err(LinkError::Driver {message, ..}) if message.contains(&expected.to_string()))
    );
}

#[test]
fn exact_library_orders_roots_within_each_directory_and_honors_z() {
    let root = jai_test_support::TestRoot::new("darwin-syslibroots");
    let sdk = Sdk {
        root: root.join("SDK"),
        version: "15.2".into(),
    };
    let extra = [root.join("overlay")];
    let name = "libextra.a";
    let install = |dir: PathBuf| {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), []).unwrap();
        dir.join(name)
    };
    let resolve = |raw: &[PathBuf], no_standard| {
        let options = raw::RawOptions {
            syslibroots: extra.to_vec(),
            library_paths: raw.to_vec(),
            no_standard_paths: no_standard,
            ..Default::default()
        };
        system_file(name, &exact_search_paths(&options, [&[], &[]], &sdk)?)
    };
    install(extra[0].join("usr/local/lib"));
    let sdk_file = install(sdk.root.join("usr/lib"));
    assert_eq!(resolve(&[], false).unwrap(), sdk_file);
    let overlay = install(extra[0].join("usr/lib"));
    assert_eq!(resolve(&[], false).unwrap(), overlay);
    assert!(matches!(resolve(&[], true), Err(LinkError::Target(_))));
    assert_eq!(resolve(&["/usr/lib".into()], true).unwrap(), overlay);
}

#[test]
fn dylib_keeps_install_name_exports_and_exact_system_filename() {
    let root = jai_test_support::TestRoot::new("macho-library");
    let sdk = Sdk {
        root: root.join("SDK"),
        version: "14.0".into(),
    };
    let mut plan = LinkPlan::new(
        OutputKind::SharedLibrary,
        "dir/libanswer.dylib",
        FrozenTarget::of(Target::MacosArm64),
    )
    .with_exports(["answer"]);
    plan.objects.push("lib.o".into());
    plan.libraries.push(":libtest.2.dylib".into());
    let lib = sdk.root.join("usr/lib");
    std::fs::create_dir_all(&lib).unwrap();
    std::fs::write(lib.join("libtest.2.a"), []).unwrap();
    let runtime = RuntimeLinkInputs::default();
    assert!(render(&plan, &runtime, &sdk, &[]).is_err());
    let stub = lib.join("libtest.2.tbd");
    std::fs::write(&stub, []).unwrap();
    let args = render(&plan, &runtime, &sdk, &[]).unwrap();
    assert!(
        args.windows(2)
            .any(|pair| pair == ["-install_name", "@rpath/libanswer.dylib"])
    );
    assert!(args.windows(2).any(|pair| pair == ["-arch", "arm64"]));
    assert!(
        args.windows(2)
            .any(|pair| pair == ["-exported_symbol", "_answer"])
    );
    assert!(args.contains(&stub.into_os_string()));
    plan.libraries[0] = ":libtest.2.tbd".into();
    let explicit = render(&plan, &runtime, &sdk, &[]).unwrap();
    assert_eq!(explicit, args);
    assert!(args.iter().any(|arg| arg == "-dylib"));
    assert!(!args.iter().any(|arg| arg == "-e" || arg == "-pie"));
}

#[cfg(unix)]
#[test]
fn path_bytes_survive_response_file_and_option_disambiguation() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    for input in [b"@input\xff".as_slice(), b"-input\xff"] {
        let name = OsStr::from_bytes(input);
        assert_eq!(
            operand(Path::new(name)),
            Path::new(".").join(name).into_os_string()
        );
    }
}

#[cfg(target_os = "macos")]
#[test]
fn native_dylib_can_be_loaded_by_its_executable_neighbor() {
    use std::process::Command;
    let root = jai_test_support::TestRoot::new("macho-load");
    let target = FrozenTarget::of(Target::HOST);
    let object = |name: &str, code: &str| {
        let source = root.join(format!("{name}.c"));
        let output = root.join(format!("{name}.o"));
        std::fs::write(&source, code).unwrap();
        assert!(
            Command::new(jai_test_support::require_llvm_tool("clang"))
                .args(["-target", target.codegen_triple(), "-c", "-o"])
                .arg(&output)
                .arg(source)
                .status()
                .unwrap()
                .success()
        );
        output
    };
    let linker = crate::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"));
    let mut library = LinkPlan::new(
        OutputKind::SharedLibrary,
        root.join("lib answer.dylib"),
        target.clone(),
    )
    .with_exports(["answer"]);
    library
        .objects
        .push(object("library", "int answer(void) { return 42; }"));
    let dylib = linker.link(&library).unwrap();
    let mut exe = LinkPlan::new(OutputKind::Executable, root.join("caller"), target.clone());
    exe.startup = Some(StartupPlan::c_runtime());
    exe.objects.push(object(
        "program",
        "int answer(void); int main(void) { return answer(); }",
    ));
    exe.archive_inputs.push(dylib.path.into());
    exe.raw_args
        .extend(["-rpath", "@executable_path"].map(OsString::from));
    let caller = linker.link(&exe).unwrap();
    assert_eq!(Command::new(caller.path).status().unwrap().code(), Some(42));
}

#[test]
fn native_library_path_follows_explicit_paths_and_precedes_sdk() {
    let root = jai_test_support::TestRoot::new("darwin-library-path");
    let sdk = Sdk {
        root: root.join("SDK"),
        version: "15.2".into(),
    };
    let target = Target::MacosX64;
    let mut plan = LinkPlan::new(OutputKind::Executable, "program", FrozenTarget::of(target));
    plan.raw_args.push("-Lfirst".into());
    plan.search_paths.push("second".into());
    plan.libraries
        .extend(["SDL2", ":libextra.dylib"].map(String::from));
    let dir = root.join("third path é");
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("libextra.dylib");
    std::fs::write(&file, []).unwrap();
    let paths = native_library_paths(target, target, || {
        Some(std::env::join_paths([Path::new(""), &dir]).unwrap())
    });
    assert_eq!(paths.as_slice(), std::slice::from_ref(&dir));
    let system = sdk.root.join("usr/lib");
    std::fs::create_dir_all(&system).unwrap();
    std::fs::write(system.join("libextra.tbd"), []).unwrap();
    let args = render(&plan, &RuntimeLinkInputs::default(), &sdk, &paths).unwrap();
    let expected = [
        OsString::from("-L"),
        "second".into(),
        "-L".into(),
        dir.into_os_string(),
        "-lSDL2".into(),
        file.into_os_string(),
    ];
    assert!(
        args.windows(expected.len())
            .any(|window| window == expected)
    );
    assert!(
        native_library_paths(target, Target::MacosArm64, || panic!("read host paths")).is_empty()
    );
    assert!(
        native_library_paths(target, Target::LinuxX64, || panic!("read host paths")).is_empty()
    );
}

#[test]
fn exact_library_uses_first_raw_search_directory() {
    let root = jai_test_support::TestRoot::new("darwin-raw-search");
    let sdk = Sdk {
        root: root.join("SDK"),
        version: "15.2".into(),
    };
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        "program",
        FrozenTarget::of(Target::MacosX64),
    );
    let first = root.join("first path é");
    let second = root.join("registered");
    for dir in [&first, &second] {
        std::fs::create_dir(dir).unwrap();
        for file in ["libextra.a", "libextra.dylib"] {
            std::fs::write(dir.join(file), []).unwrap();
        }
    }
    plan.search_paths.push(second.clone());
    plan.libraries
        .extend(["extra", ":libextra.a", ":libextra.dylib"].map(String::from));
    let mut joined = OsString::from("-L");
    joined.push(&first);
    for (raw, expected) in [
        (vec![joined.clone()], &first),
        (vec!["-L".into(), first.clone().into_os_string()], &first),
        (
            vec![
                "-rpath".into(),
                joined.clone(),
                "-alias".into(),
                "_symbol".into(),
                joined,
            ],
            &second,
        ),
    ] {
        plan.raw_args = raw;
        let args = render(&plan, &RuntimeLinkInputs::default(), &sdk, &[]).unwrap();
        assert!(
            args.windows(plan.raw_args.len())
                .any(|window| window == plan.raw_args)
        );
        assert!(args.ends_with(&[
            "-lextra".into(),
            expected.join("libextra.a").into_os_string(),
            expected.join("libextra.dylib").into_os_string(),
            "-lSystem".into(),
        ]));
    }
}

#[cfg(unix)]
#[test]
fn raw_library_directories_preserve_native_bytes_and_order() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let args = [
        OsStr::from_bytes(b"-Lfirst\xff").to_owned(),
        "-L".into(),
        OsStr::from_bytes(b"-Lsecond\xfe").to_owned(),
    ];
    assert_eq!(raw::RawOptions::parse(&args).unwrap().library_paths, [
        PathBuf::from(OsStr::from_bytes(b"first\xff")),
        PathBuf::from(OsStr::from_bytes(b"-Lsecond\xfe"))
    ]);
}

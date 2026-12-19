//! A published native program must survive the compiler and run from its reported path.
use std::env::consts::EXE_SUFFIX;
use std::fs;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

fn invoke(root: &TestRoot, args: &[&str]) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.path())
        .env_remove("JAI_MODULES_DIR")
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "{args:?}: {out:?}");
    out
}

fn child(out: Output) {
    assert!(out.status.success(), "{out:?}");
    assert_eq!(out.stdout, b"native stdout\n", "{out:?}");
    assert_eq!(out.stderr, b"native stderr\n", "{out:?}");
}

#[test]
fn native_outputs() {
    let root = TestRoot::new("native-outputs");
    fs::create_dir(root.join("src")).unwrap();
    fs::write(
        root.join("src/app.v1.jai"),
        r#"#import "Basic";
#program_export "answer" answer :: () -> s32 #c_call { return 42; }
main :: () {
    write_string("native stdout\n");
    write_string("native stderr\n", to_standard_error = true);
}"#,
    )
    .unwrap();
    let retained = |name: &str| {
        let path = root.join(name);
        // Windows process lookup alone cannot prove the exact filename exists.
        assert!(
            path.metadata().unwrap().is_file(),
            "{} missing",
            path.display()
        );
        child(Command::new(path).output().unwrap());
    };
    let built = invoke(&root, &["build", "src/app.v1.jai"]);
    assert!(built.stdout.is_empty(), "{built:?}");
    let expected = format!("app.v1{EXE_SUFFIX}");
    let stderr = String::from_utf8(built.stderr).unwrap();
    let mut lines = stderr.lines();
    let built = lines.find_map(|line| line.strip_prefix("Built ")).unwrap();
    assert!(built.ends_with(&expected), "{stderr}");
    let image = std::path::Path::new(built);
    if cfg!(windows) {
        let pdb = image.with_extension("pdb");
        let lib = image.with_extension("lib");
        assert!(
            root.path().join(&pdb).metadata().unwrap().is_file()
                && root.path().join(&lib).metadata().unwrap().is_file(),
            "{stderr}"
        );
        assert_eq!(
            lines.next().unwrap(),
            format!("Debug symbols: {}", pdb.display())
        );
        assert_eq!(
            lines.next().unwrap(),
            format!("Import library: {}", lib.display())
        );
    } else if cfg!(target_os = "macos") {
        let bundle = image.with_added_extension("dSYM");
        assert!(
            root.path().join(&bundle).metadata().unwrap().is_dir(),
            "{stderr}"
        );
        assert_eq!(
            lines.next().unwrap(),
            format!("Debug symbols: {}", bundle.display())
        );
    }
    assert!(
        !lines
            .any(|line| line.starts_with("Debug symbols:") || line.starts_with("Import library:")),
        "{stderr}"
    );
    retained(&format!("src/{expected}"));

    child(invoke(&root, &[
        "run",
        "src/app.v1.jai",
        "-release",
        "-exe",
        "例 exact",
        "-quiet",
    ]));
    retained("src/例 exact");
    child(invoke(&root, &[
        "src/app.v1.jai",
        "+Autorun",
        "---",
        "--output",
        "./plugin exact",
        "--quiet",
    ]));
    retained("plugin exact");
    child(invoke(&root, &[
        "src/app.v1.jai",
        "-output_path",
        ".",
        "-quiet",
        "+Autorun",
        "---",
        "--release",
    ]));
    retained(&expected);

    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "delegate";
    set_build_options(o, w);
    add_build_file("src/app.v1.jai", w);
}"#,
    )
    .unwrap();
    let meta = invoke(&root, &["meta", "build.jai", "--quiet"]);
    assert!(meta.stdout.is_empty() && meta.stderr.is_empty(), "{meta:?}");
    retained(&format!("delegate{EXE_SUFFIX}"));
    let exact = invoke(&root, &[
        "meta",
        "build.jai",
        "--release",
        "-o",
        "delegate.bin",
        "--quiet",
    ]);
    assert!(
        exact.stdout.is_empty() && exact.stderr.is_empty(),
        "{exact:?}"
    );
    retained("delegate.bin");
}

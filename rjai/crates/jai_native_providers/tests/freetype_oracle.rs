#![forbid(unsafe_code)]

use std::ffi::OsStr;
use std::fs;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use jai_module_libraries::{
    ArtifactKind, ModuleLibraryIdentity, ProviderAbi, ProviderCatalog, ProviderRecipeConfiguration,
    ProviderUse,
};

const RECEIPT_PATH: &str = jai_native_providers::BUILD_RECEIPT_PATH;
const FONT: &[u8] = include_bytes!("fixtures/Vera.ttf");
const INCLUDE_HEADERS: &[&str] = &[
    "freetype.h",
    "tttables.h",
    "ftlcdfil.h",
    "ftmodapi.h",
    "ftoutln.h",
    "ftbitmap.h",
    "ftglyph.h",
    "ftmm.h",
    "ftcolor.h",
    "fterrors.h",
];

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "jai-freetype-oracle 字-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn run(program: &OsStr, args: &[&OsStr], env: &[(&str, &OsStr)]) -> Output {
    run_in(program, args, env, None)
}

fn run_in(
    program: &OsStr,
    args: &[&OsStr],
    env: &[(&str, &OsStr)],
    directory: Option<&Path>,
) -> Output {
    let mut command = Command::new(program);
    command.args(args);
    if let Some(directory) = directory {
        command.current_dir(directory);
    }
    for (name, value) in env {
        command.env(name, value);
    }
    let output = command.output().unwrap_or_else(|error| {
        panic!(
            "cannot execute child {program:?} {args:?}: {error}",
            program = program,
            args = args
        )
    });
    #[cfg(unix)]
    let signal = output.status.signal();
    #[cfg(not(unix))]
    let signal = Option::<i32>::None;
    let receipt = serde_json::json!({
        "program": program.to_string_lossy(),
        "arguments": args.iter().map(|argument| argument.to_string_lossy()).collect::<Vec<_>>(),
        "environment": env.iter().map(|(name, value)| ((*name).to_owned(), value.to_string_lossy())).collect::<Vec<_>>(),
        "exit_code": output.status.code(),
        "signal": signal,
        "success": output.status.success(),
        "stdout": String::from_utf8_lossy(&output.stdout),
        "stderr": String::from_utf8_lossy(&output.stderr),
    });
    eprintln!("child receipt: {receipt}");
    assert!(
        output.status.success(),
        "child failed: {program:?} {args:?}\nexit: {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
        program = program,
        args = args
    );
    output
}

fn c_string(output: &Output) -> String {
    let report = String::from_utf8(output.stdout.clone()).expect("C oracle output is UTF-8");
    #[cfg(windows)]
    let report = report.replace("\r\n", "\n");
    report
}

fn expected_exports(include_root: &Path) -> std::collections::BTreeSet<String> {
    let mut exports = std::collections::BTreeSet::new();
    for header in INCLUDE_HEADERS {
        let source = fs::read_to_string(include_root.join("freetype").join(header))
            .unwrap_or_else(|error| panic!("cannot read configured {header}: {error}"));
        let source = without_comments(&source);
        let mut remaining = source.as_str();
        while let Some(index) = remaining.find("FT_EXPORT") {
            remaining = &remaining[index + "FT_EXPORT".len()..];
            let declaration = remaining.trim_start();
            let Some(declaration) = declaration.strip_prefix('(') else {
                continue;
            };
            let Some(close) = declaration.find(')') else {
                continue;
            };
            let after_return = declaration[close + 1..].trim_start();
            let symbol_end = after_return
                .find(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                .unwrap_or(after_return.len());
            let symbol = &after_return[..symbol_end];
            if symbol.starts_with("FT_") && after_return[symbol_end..].trim_start().starts_with('(')
            {
                exports.insert(symbol.to_owned());
            }
        }
    }
    exports
}

fn without_comments(source: &str) -> String {
    let mut result = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    let mut quote = None;
    while let Some(character) = chars.next() {
        if let Some(delimiter) = quote {
            result.push(character);
            if character == '\\' {
                if let Some(escaped) = chars.next() {
                    result.push(escaped);
                }
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        if character == '"' || character == '\'' {
            quote = Some(character);
            result.push(character);
            continue;
        }
        if character == '/' && chars.peek() == Some(&'*') {
            chars.next();
            while let Some(character) = chars.next() {
                if character == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    break;
                }
            }
            continue;
        }
        if character == '/' && chars.peek() == Some(&'/') {
            chars.next();
            for character in chars.by_ref() {
                if character == '\n' {
                    result.push('\n');
                    break;
                }
            }
            continue;
        }
        result.push(character);
    }
    result
}

fn defined_symbols(output: &Output) -> std::collections::BTreeSet<String> {
    String::from_utf8(output.stdout.clone())
        .expect("llvm-nm output is UTF-8")
        .lines()
        .filter_map(|line| line.split_whitespace().last())
        .map(|symbol| {
            if cfg!(target_os = "macos") {
                symbol.strip_prefix('_').unwrap_or(symbol)
            } else {
                symbol
            }
        })
        .filter(|symbol| symbol.starts_with("FT_"))
        .map(str::to_owned)
        .collect()
}

#[test]
fn freetype_archive_and_shared_provider_match_independent_c_observations() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules");
    let catalog = Arc::new(
        ProviderCatalog::development(
            &root,
            &[PathBuf::from(RECEIPT_PATH)],
            Path::new(RECEIPT_PATH).parent().unwrap(),
        )
        .unwrap(),
    );
    let archive = catalog
        .select(
            ModuleLibraryIdentity::FreeType,
            ProviderUse::TargetLink(ProviderAbi::current_process().unwrap()),
        )
        .unwrap();
    let shared = catalog
        .select(ModuleLibraryIdentity::FreeType, ProviderUse::HostLoad)
        .unwrap();
    assert_eq!(archive.kind(), ArtifactKind::StaticArchive);
    assert_eq!(shared.kind(), ArtifactKind::SharedObject);
    assert_eq!(
        archive.build().source_id,
        shared.build().source_id,
        "archive and shared object must come from the same provider source"
    );
    assert_eq!(
        archive.build().configuration,
        shared.build().configuration,
        "archive and shared object must carry one configuration identity"
    );
    assert_ne!(archive.path(), shared.path());

    let scratch = TestDirectory::new();
    let font_path = scratch.0.join("Vera.ttf");
    fs::write(&font_path, FONT).unwrap();
    fs::write(
        scratch.0.join("COPYRIGHT.TXT"),
        include_bytes!("fixtures/COPYRIGHT.TXT"),
    )
    .unwrap();
    let source_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../modules/freetype/tests/provider_oracle.c");
    let compiler = match &archive.configuration().recipe {
        ProviderRecipeConfiguration::FreeType(recipe) => PathBuf::from(&recipe.cc.filename),
        _ => panic!("FreeType selection has a non-FreeType recipe"),
    };
    #[cfg(windows)]
    let compiler = std::env::var_os("JAI_CLANG").map_or(compiler, PathBuf::from);
    let include = archive.header_include_path();
    #[cfg(unix)]
    let shared_input = shared.path().to_owned();
    #[cfg(windows)]
    let shared_env: [(&str, &OsStr); 0] = [];
    #[cfg(unix)]
    let mut shared_env = Vec::new();
    #[cfg(target_os = "linux")]
    {
        std::os::unix::fs::symlink(shared.path(), scratch.0.join("libfreetype.so.6")).unwrap();
        shared_env.push(("LD_LIBRARY_PATH", scratch.0.as_os_str()));
    }
    #[cfg(target_os = "macos")]
    {
        std::os::unix::fs::symlink(shared.path(), scratch.0.join("libfreetype.dylib")).unwrap();
        shared_env.push(("DYLD_LIBRARY_PATH", scratch.0.as_os_str()));
    }
    #[cfg(windows)]
    let (shared_input, shared_library_path) = {
        // The build receipt intentionally publishes no import library. Make
        // one for this consumer from the independent C header inventory.
        use std::ffi::OsString;
        let def = scratch.0.join("oracle.def");
        let dll = scratch.0.join("freetype.dll");
        let mut exports = String::from("EXPORTS\n");
        for name in expected_exports(&include) {
            exports.push_str(&name);
            exports.push('\n');
        }
        fs::write(&def, exports).unwrap();
        let shared_input = scratch.0.join("oracle.lib");
        let mut input = OsString::from("/def:");
        input.push(def);
        let mut output = OsString::from("/implib:");
        output.push(&shared_input);
        run_in(
            OsStr::new("lld-link"),
            &[
                OsStr::new("/dll"),
                OsStr::new("/noentry"),
                OsStr::new(if archive.abi() == ProviderAbi::WindowsAarch64Msvc {
                    "/machine:arm64"
                } else {
                    "/machine:x64"
                }),
                OsStr::new("/out:freetype.dll"),
                &input,
                &output,
            ],
            &[],
            Some(&scratch.0),
        );
        // Stage the pinned provider only after the linker has finished using
        // the DLL name. Never let a generated output replace the test input.
        fs::copy(shared.path(), &dll).unwrap();
        assert_eq!(fs::read(&dll).unwrap(), fs::read(shared.path()).unwrap());
        (shared_input, dll.canonicalize().unwrap())
    };
    #[cfg(not(windows))]
    let shared_library_path = shared_input.canonicalize().unwrap();
    let build = |name: &str, library: &Path, dynamic: bool| {
        let executable = scratch
            .0
            .join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
        let mut args = vec![
            OsStr::new("-std=c11"),
            OsStr::new("-I"),
            include.as_os_str(),
            source_path.as_os_str(),
            library.as_os_str(),
        ];
        if dynamic {
            args.push(OsStr::new("-DJAI_SHARED_PROVIDER"));
        }
        if cfg!(target_os = "linux") {
            args.push(OsStr::new("-ldl"));
        }
        if cfg!(windows) {
            if archive.abi() == ProviderAbi::WindowsAarch64Msvc {
                args.push(OsStr::new("--target=aarch64-pc-windows-msvc"));
            }
            // The clang driver still injects libcmt on its link line even
            // when the compiled object requests the DLL runtime.
            args.extend([
                OsStr::new("-fuse-ld=lld"),
                OsStr::new("-fms-runtime-lib=dll"),
                OsStr::new("-Xlinker"),
                OsStr::new("/NODEFAULTLIB:libcmt"),
                OsStr::new("-Xlinker"),
                OsStr::new("/DEFAULTLIB:msvcrt"),
                OsStr::new("-lkernel32"),
            ]);
        }
        args.extend([OsStr::new("-o"), executable.as_os_str()]);
        run(compiler.as_os_str(), &args, &[]);
        executable
    };
    let native = build("archive-oracle", archive.path(), false);
    let shared_executable = build("shared-oracle", &shared_input, true);
    // FreeType's Windows filename API uses the active process code page.
    // Keep the fixture name independent of the test directory's encoding.
    let font_arg = font_path.file_name().unwrap();
    let native_output = run_in(native.as_os_str(), &[font_arg], &[], Some(&scratch.0));
    let shared_output = run_in(
        shared_executable.as_os_str(),
        &[font_arg],
        &shared_env,
        Some(&scratch.0),
    );

    let native_report = c_string(&native_output);
    let shared_report = c_string(&shared_output);
    for report in [&native_report, &shared_report] {
        assert!(report.contains("init\t0\t1\n"), "{report}");
        assert!(report.contains("version\t2\t14\t3\n"), "{report}");
        assert!(report.contains("done_face\t0\n"), "{report}");
        assert!(report.contains("done_memory_face\t0\n"), "{report}");
        assert!(report.contains("done_library\t0\n"), "{report}");
        assert!(report.contains("missing_face_error\t"), "{report}");
        assert!(report.contains("malformed_memory_error\t"), "{report}");
        assert!(report.contains("face_file\t0\t1\n"), "{report}");
        assert!(report.contains("face_memory\t0\t1\t65932\n"), "{report}");
        assert!(report.contains("face_stream\t0\t1\n"), "{report}");

        let records = report
            .lines()
            .filter(|line| line.starts_with("record\t"))
            .count();
        let fields = report
            .lines()
            .filter(|line| line.starts_with("field\t"))
            .count();
        assert_eq!(
            records, 68,
            "independent configured-header layout record count"
        );
        assert_eq!(
            fields, 437,
            "independent configured-header layout field count"
        );
        for glyph in ["normal", "mono", "sdf"] {
            let glyph_row = report
                .lines()
                .find(|line| line.starts_with(&format!("glyph\t{glyph}\t")))
                .unwrap_or_else(|| panic!("missing {glyph} glyph observation:\n{report}"));
            assert!(glyph_row.split('\t').count() == 7, "{glyph_row}");
            let bitmap_row = report
                .lines()
                .find(|line| line.starts_with(&format!("bitmap\t{glyph}\t")))
                .unwrap_or_else(|| panic!("missing {glyph} bitmap observation:\n{report}"));
            let columns = bitmap_row.split('\t').collect::<Vec<_>>();
            assert_eq!(columns.len(), 7, "{bitmap_row}");
            assert!(!columns[1].is_empty() && columns[2].parse::<u32>().unwrap() > 0);
            assert!(columns[3].parse::<i32>().unwrap() != 0);
            assert!(columns[5].parse::<usize>().unwrap() > 0);
        }
    }
    assert!(
        native_report.contains("provider\tarchive\n"),
        "{native_report}"
    );
    let loaded = shared_report
        .lines()
        .find_map(|line| line.strip_prefix("provider\tshared\t"))
        .expect("shared C observer reports the loaded provider path");
    #[cfg(windows)]
    let loaded = {
        use std::os::windows::ffi::OsStringExt;
        let units = loaded.as_bytes().chunks_exact(4);
        assert!(units.remainder().is_empty());
        let wide = units
            .map(|unit| u16::from_str_radix(std::str::from_utf8(unit).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        std::ffi::OsString::from_wide(&wide)
    };
    assert_eq!(
        PathBuf::from(loaded).canonicalize().unwrap(),
        shared_library_path
    );
    fn observations(report: &str) -> Vec<&str> {
        report
            .lines()
            .filter(|line| !line.starts_with("provider\t"))
            .collect()
    }
    assert_eq!(observations(&native_report), observations(&shared_report));

    let expected = expected_exports(&archive.header_include_path());
    assert_eq!(expected.len(), 123, "adopted public export inventory");
    let llvm_nm = OsStr::new("llvm-nm");
    let archive_symbols = run(
        llvm_nm,
        &[
            OsStr::new("--defined-only"),
            OsStr::new("--extern-only"),
            archive.path().as_os_str(),
        ],
        &[],
    );
    let shared_symbols = if cfg!(windows) {
        run(
            OsStr::new("llvm-readobj"),
            &[OsStr::new("--coff-exports"), shared.path().as_os_str()],
            &[],
        )
    } else {
        let mut args = vec![
            OsStr::new("--defined-only"),
            OsStr::new("--extern-only"),
            shared.path().as_os_str(),
        ];
        if cfg!(target_os = "linux") {
            args.insert(0, OsStr::new("--dynamic"));
        }
        run(llvm_nm, &args, &[])
    };
    for (kind, output) in [("archive", archive_symbols), ("shared", shared_symbols)] {
        let actual = defined_symbols(&output);
        let missing = expected.difference(&actual).cloned().collect::<Vec<_>>();
        assert!(
            missing.is_empty(),
            "{kind} omits public exports: {missing:?}"
        );
    }
}

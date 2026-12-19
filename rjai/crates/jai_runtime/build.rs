#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap();
    let target = env::var("TARGET").unwrap();
    let msvc = env::var("CARGO_CFG_TARGET_ENV").unwrap() == "msvc";
    let archive_path = |name: &str| {
        out_dir.join(if msvc {
            format!("{name}.lib")
        } else {
            format!("lib{name}.a")
        })
    };
    let archive = archive_path("jai_foreign_support");
    let i128_archive = archive_path("jai_i128_builtins");

    let mut support = cc::Build::new();
    support.opt_level(2).cargo_metadata(false);
    if msvc {
        // cl.exe has no __int128. Let cc find clang-cl and its target SDK,
        // respecting an explicit target compiler instead of overriding it.
        support.prefer_clang_cl_over_msvc(true);
        assert!(
            support.get_compiler().is_like_clang_cl(),
            "{target} runtime requires clang-cl; set CC_{}",
            target.replace('-', "_")
        );
    } else {
        support.pic(true);
    }
    // Foreign callers can enter with non-default FP controls, including
    // through allocator callbacks and thread-exit destructors.
    if msvc {
        support.flag("/fp:strict");
    } else if support.get_compiler().is_like_clang() {
        support.flag("-ffp-model=strict");
    } else {
        support.flag("-frounding-math").flag("-ftrapping-math");
    }
    if os == "linux" {
        support.flag("-ffreestanding").flag("-fno-stack-protector");
    } else {
        // Bundle the hosted entries in jai_runtime only. Neither standalone
        // archive should pull in the heap or the Rust archive.
        let tool = support.get_compiler();
        println!(
            "cargo:rustc-env=JAI_RUNTIME_TEST_CC={}",
            tool.path()
                .to_str()
                .expect("Cargo needs a Unicode compiler path")
        );
        let mut hosted = support.clone();
        hosted
            .file(manifest_dir.join("src/hosted.c"))
            .include(env::var_os("DEP_MIMALLOC_INCLUDE_DIR").expect("mimalloc headers"))
            .include(&out_dir);
        write_allocator_abi(&out_dir);
        hosted.compile("jai_hosted");
        println!("cargo:rustc-link-lib=static=jai_hosted");
    }
    // Separate members: a program that needs neither facility gets neither.
    let mut native = support.clone();
    native.file(manifest_dir.join(format!("src/channel_{os}.c")));
    if os != "macos" {
        native.file(manifest_dir.join("src/thread_group.c"));
    }
    native.compile("jai_native");
    println!("cargo:rustc-link-lib=static=jai_native");
    // cc's link metadata is disabled for the two independent archives.
    // Still invalidate their identity when a target-specific tool changes.
    let source = runtime_source_identity(&manifest_dir);
    let identity = runtime_archive_identity(&source, &target);
    let source = source.to_hex();
    let identity_source = out_dir.join("runtime_archive_identity.rs");
    let identity_source_temporary = out_dir.join("runtime_archive_identity.rs.tmp");
    fs::write(
        &identity_source_temporary,
        format!(
            r#"pub const RUNTIME_ARCHIVE_IDENTITY: &str = "{identity}";
pub const RUNTIME_SOURCE_IDENTITY: &str = "{source}";
pub const RUNTIME_IDENTITY: jai_runtime_abi::RuntimeIdentity = jai_runtime_abi::RuntimeIdentity {{
    archive: RUNTIME_ARCHIVE_IDENTITY,
    source: RUNTIME_SOURCE_IDENTITY,
}};
#[unsafe(export_name = "jai_runtime_archive_identity_{identity}")]
#[unsafe(naked)]
pub extern "C" fn runtime_archive_identity() {{ core::arch::naked_asm!("ret"); }}
#[unsafe(export_name = "jai_runtime_source_identity_{source}")]
#[unsafe(naked)]
pub extern "C" fn runtime_source_identity() {{ core::arch::naked_asm!("ret"); }}
"#,
        ),
    )
    .unwrap_or_else(|error| {
        panic!(
            "failed to write runtime archive identity source {}: {error}",
            identity_source_temporary.display()
        )
    });
    fs::rename(&identity_source_temporary, &identity_source).unwrap_or_else(|error| {
        panic!(
            "failed to publish runtime archive identity source {}: {error}",
            identity_source.display()
        )
    });

    let mut foreign_support = support.clone();
    foreign_support.file(manifest_dir.join("src/foreign_support.c"));
    if msvc {
        // A separate archive member keeps the argument adapter out of DLLs
        // and binaries supplying their own C entry point.
        foreign_support.file(manifest_dir.join("src/windows_argv.c"));
    }
    if os == "linux" && env::var("CARGO_CFG_TARGET_ARCH").unwrap() == "x86_64" {
        // Freestanding `_start` need not provide the SysV stack alignment
        // required by SSE-enabled C code in this archive.
        foreign_support.flag("-mstackrealign");
    }
    foreign_support.compile("jai_foreign_support");

    // Keep platform unwind metadata for hosted ABIs, notably Win64 SEH.
    support.file(manifest_dir.join("src/i128_builtins.c"));
    if os == "linux" {
        support
            .flag("-fno-builtin")
            .flag("-fno-asynchronous-unwind-tables")
            .flag("-fno-unwind-tables")
            .flag("-fno-exceptions");
    }
    support.compile("jai_i128_builtins");

    // Unit-test extern blocks attach these symbols by name. The search path
    // alone does not add the C objects to libjai_runtime.a.
    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-env=JAI_RUNTIME_TARGET_TRIPLE={target}");
    println!("cargo:rustc-env=JAI_RUNTIME_SOURCE_IDENTITY={source}");
    println!("cargo:rustc-env=JAI_RUNTIME_ARCHIVE_IDENTITY={identity}");
    println!(
        "cargo:rustc-env=JAI_RUNTIME_FOREIGN_SUPPORT_ARCHIVE={}",
        archive.display()
    );
    println!(
        "cargo:rustc-env=JAI_RUNTIME_I128_BUILTINS_ARCHIVE={}",
        i128_archive.display()
    );
}

fn write_allocator_abi(out: &Path) {
    use jai_runtime_abi::allocator_mode::*;
    use jai_runtime_abi::snapshot::{COFF_BLOCK_BASE, MACHO_BLOCK_BASE, MACHO_BLOCK_SECTION};
    use jai_runtime_abi::{DEFAULT_ALLOCATOR_CAPS, DEFAULT_ALLOCATOR_NAME};
    let bytes = DEFAULT_ALLOCATOR_NAME
        .as_bytes()
        .iter()
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let header = format!(
        "#define JAI_COFF_BEGIN \"{COFF_BLOCK_BASE}$A\"\n#define JAI_COFF_END \"{COFF_BLOCK_BASE}$Z\"\n\
         #define JAI_MACHO_NAME \"{MACHO_BLOCK_BASE}\"\n\
         #define JAI_MACHO_SECTION \"{MACHO_BLOCK_SECTION}\"\n\
         #define JAI_ALLOCATE {ALLOCATE}\n#define JAI_RESIZE {RESIZE}\n#define JAI_FREE {FREE}\n\
         #define JAI_IS_THIS_YOURS {IS_THIS_YOURS}\n#define JAI_CAPS {CAPS}\n\
         #define JAI_DEFAULT_CAPS {DEFAULT_ALLOCATOR_CAPS}\n\
         static const unsigned char allocator_name[] = {{ {bytes} }};\n"
    );
    fs::write(out.join("allocator_abi.h"), header).expect("write hosted allocator ABI");
}

// This digest describes the compiler's inputs, not the current checkout at
// link time. Keep all profile, toolchain and target inputs in the archive hash.
fn runtime_source_identity(manifest_dir: &Path) -> blake3::Hash {
    let workspace = manifest_dir
        .parent()
        .and_then(Path::parent)
        .expect("runtime workspace");
    // Inherited dependency features can change without changing Cargo.lock.
    let mut inputs = vec![
        workspace.join("Cargo.toml"),
        workspace.join("Cargo.lock"),
        manifest_dir.join("build.rs"),
    ];
    // The archive bundles these crates, and the ABI crate defines constants
    // generated code relies on.
    let crates = manifest_dir
        .parent()
        .expect("runtime manifest has a parent");
    for crate_dir in [
        manifest_dir.to_path_buf(),
        crates.join("jai_runtime_abi"),
        crates.join("jai_runtime_staticlib"),
    ] {
        inputs.push(crate_dir.join("Cargo.toml"));
        collect_runtime_sources(&crate_dir.join("src"), &mut inputs);
    }
    let mut inputs: Vec<_> = inputs
        .into_iter()
        .map(|path| {
            let relative = path
                .strip_prefix(workspace)
                .expect("runtime input belongs to workspace");
            let name = relative
                .iter()
                .map(|part| part.as_encoded_bytes())
                .collect::<Vec<_>>()
                .join(&b'/');
            (name, path)
        })
        .collect();
    inputs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-runtime-source-identity-v1\0");
    for (name, path) in inputs {
        hasher.update(&name);
        hasher.update(&[0]);
        let bytes = fs::read(&path).unwrap_or_else(|error| {
            panic!(
                "failed to read runtime identity input {}: {error}",
                path.display()
            )
        });
        // Git checkouts may use CRLF. Preserve lone CR and final newline presence.
        for line in bytes.split_inclusive(|&byte| byte == b'\n') {
            if let Some(text) = line.strip_suffix(b"\r\n") {
                hasher.update(text);
                hasher.update(b"\n");
            } else {
                hasher.update(line);
            }
        }
        hasher.update(&[0]);
        println!("cargo:rerun-if-changed={}", path.display());
    }
    hasher.finalize()
}

fn runtime_archive_identity(source: &blake3::Hash, target: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-runtime-archive-identity-v1\0");
    hasher.update(source.as_bytes());
    for key in ["AR", "CC", "CXX", "CFLAGS", "CXXFLAGS", "ARFLAGS"] {
        for variable in [
            key.to_owned(),
            format!("{key}_{target}"),
            format!("{key}_{}", target.replace('-', "_")),
            format!("TARGET_{key}"),
            format!("HOST_{key}"),
        ] {
            hash_environment(&mut hasher, &variable);
        }
    }
    for variable in [
        "CC_PREFER_CLANG_CL_OVER_MSVC",
        "MACOSX_DEPLOYMENT_TARGET",
        "SDKROOT",
        "CARGO_CFG_TARGET_FEATURE",
        "CARGO_CFG_TARGET_ARCH",
        "CARGO_CFG_TARGET_ENDIAN",
        "CARGO_CFG_TARGET_ENV",
        "CARGO_CFG_TARGET_FAMILY",
        "CARGO_CFG_TARGET_OS",
        "CARGO_CFG_TARGET_POINTER_WIDTH",
        "DEBUG",
        "HOST",
        "OPT_LEVEL",
        "PROFILE",
        "RUSTC",
        "TARGET",
    ] {
        hash_environment(&mut hasher, variable);
    }
    let rustc = env::var_os("RUSTC").expect("Cargo did not provide RUSTC");
    let output = Command::new(&rustc)
        .arg("-vV")
        .output()
        .unwrap_or_else(|error| {
            panic!(
                "failed to identify Rust compiler {}: {error}",
                Path::new(&rustc).display()
            )
        });
    if !output.status.success() {
        panic!(
            "{} -vV failed while deriving runtime archive identity",
            Path::new(&rustc).display()
        );
    }
    hasher.update(&output.stdout);
    hasher.finalize().to_hex().to_string()
}

fn collect_runtime_sources(directory: &Path, inputs: &mut Vec<PathBuf>) {
    // A newly added module must invalidate the digest too.
    println!("cargo:rerun-if-changed={}", directory.display());
    for entry in fs::read_dir(directory).unwrap_or_else(|error| {
        panic!(
            "failed to read runtime source directory {}: {error}",
            directory.display()
        )
    }) {
        let path = entry
            .unwrap_or_else(|error| panic!("failed to read runtime source entry: {error}"))
            .path();
        if fs::metadata(&path)
            .unwrap_or_else(|error| {
                panic!(
                    "failed to inspect runtime source {}: {error}",
                    path.display()
                )
            })
            .is_dir()
        {
            collect_runtime_sources(&path, inputs);
        } else if matches!(
            path.extension().and_then(|extension| extension.to_str()),
            Some("rs" | "c" | "h")
        ) {
            inputs.push(path);
        }
    }
}

fn hash_environment(hasher: &mut blake3::Hasher, variable: &str) {
    println!("cargo:rerun-if-env-changed={variable}");
    hasher.update(variable.as_bytes());
    hasher.update(b"=");
    hasher.update(env::var_os(variable).unwrap_or_default().as_encoded_bytes());
    hasher.update(&[0]);
}

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

use jai_semantic_model::Target;

use super::*;

mod compiler_sections;
mod desktop_snapshot;
mod linker;
mod plan_arguments;
mod runtime_archives;
mod snapshot;
mod tool_resolution;
mod zero_sections;

fn required_linker() -> LldLinker {
    LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_archive_executable(jai_test_support::require_llvm_tool("llvm-ar"))
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn assert_elf_unwind_header(path: &Path, expected: bool) {
    let output = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-W", "-S", "-l"])
        .arg(path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(
        report
            .lines()
            .any(|line| line.contains(" .eh_frame ") && !line.contains("_hdr")),
        "{report}"
    );
    assert_eq!(report.contains(".eh_frame_hdr"), expected, "{report}");
    assert_eq!(report.contains("GNU_EH_FRAME"), expected, "{report}");
}

const ASSEMBLED_RUNTIME_IDENTITY: &str =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

const ASSEMBLED_SOURCE_IDENTITY: &str =
    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const ASSEMBLED_IDENTITY: jai_runtime_abi::RuntimeIdentity = jai_runtime_abi::RuntimeIdentity {
    archive: ASSEMBLED_RUNTIME_IDENTITY,
    source: ASSEMBLED_SOURCE_IDENTITY,
};

fn archive_name(name: &str) -> String {
    if cfg!(windows) {
        format!("{name}.lib")
    } else {
        format!("lib{name}.a")
    }
}

// Let the target C ABI supply the linker spelling, including Mach-O's prefix.
fn compile_fixture(root: &Path, target: Target, name: &str, source: &str) -> PathBuf {
    let input = root.join(format!("{name}.c"));
    let object = root.join(format!("{name}.o"));
    std::fs::write(&input, source).unwrap();
    assert!(
        Command::new(jai_test_support::require_cross_clang())
            .args([
                "-target",
                target.default_triple(),
                "-ffreestanding",
                "-c",
                "-o"
            ])
            .arg(&object)
            .arg(input)
            .status()
            .unwrap()
            .success()
    );
    object
}

fn reference(root: &Path, target: Target, symbol: &str) -> PathBuf {
    compile_fixture(
        root,
        target,
        symbol,
        &format!("extern void {symbol}(void); void probe(void) {{ {symbol}(); }}"),
    )
}

fn archive(root: &Path, name: &str, source: &str, mode: &str) -> PathBuf {
    let object = compile_fixture(root, Target::HOST, name, source);
    let path = root.join(archive_name(name));
    let format = match Target::HOST {
        Target::WindowsX64 | Target::WindowsArm64 => "--format=coff",
        Target::MacosX64 | Target::MacosArm64 => "--format=darwin",
        Target::LinuxX64 | Target::LinuxArm64 => "--format=gnu",
        Target::Wasm64 => unreachable!(),
    };
    assert!(
        Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
            .args([format, mode])
            .arg(&path)
            .arg(object)
            .status()
            .unwrap()
            .success()
    );
    path
}

fn indexed_archive(root: &Path, name: &str, source: &str) -> PathBuf {
    archive(root, name, source, "rcs")
}

fn unindexed_archive(root: &Path, name: &str, source: &str) -> PathBuf {
    archive(root, name, source, "rcS")
}

fn development_archives(root: &Path, foreign: &str, runtime: &str) -> DevelopmentArchives {
    DevelopmentArchives {
        runtime: indexed_archive(
            root,
            "jai_runtime",
            &format!(
                "{runtime}\nvoid jai_runtime_archive_identity_{ASSEMBLED_RUNTIME_IDENTITY}(void) {{}}\nvoid jai_runtime_source_identity_{ASSEMBLED_SOURCE_IDENTITY}(void) {{}}"
            ),
        ),
        runtime_identity: ASSEMBLED_IDENTITY,
        foreign_support: indexed_archive(root, "jai_foreign_support", foreign),
        i128_builtins: root.join(archive_name("jai_i128_builtins")),
    }
}

/// Write a minimal ELF64 image whose only program header has `segment_type`:
/// `PT_DYNAMIC` (2) makes it read as dynamically linked, `PT_LOAD` (1) as static.
#[cfg(unix)]
fn synthetic_elf(path: &Path, segment_type: u32) {
    synthetic_elf_with_stride(path, segment_type, 56);
}

fn synthetic_elf_with_stride(path: &Path, segment_type: u32, entry_bytes: u16) {
    let mut image = vec![0u8; 64 + usize::from(entry_bytes)];
    image[..4].copy_from_slice(b"\x7fELF");
    image[4] = 2; // ELFCLASS64
    image[5] = 1; // little-endian
    image[6] = 1; // current ELF identification version
    image[32..40].copy_from_slice(&64u64.to_le_bytes()); // e_phoff
    image[54..56].copy_from_slice(&entry_bytes.to_le_bytes()); // e_phentsize
    image[56..58].copy_from_slice(&1u16.to_le_bytes()); // e_phnum
    image[64..68].copy_from_slice(&segment_type.to_le_bytes());
    std::fs::write(path, image).unwrap();
}

fn synthetic_elf32(path: &Path, segment_type: u32, entry_bytes: u16) {
    let mut image = vec![0u8; 52 + usize::from(entry_bytes)];
    image[..4].copy_from_slice(b"\x7fELF");
    image[4] = 1; // ELFCLASS32
    image[5] = 1; // little-endian
    image[6] = 1; // current ELF identification version
    image[28..32].copy_from_slice(&52u32.to_le_bytes()); // e_phoff
    image[42..44].copy_from_slice(&entry_bytes.to_le_bytes()); // e_phentsize
    image[44..46].copy_from_slice(&1u16.to_le_bytes()); // e_phnum
    image[52..56].copy_from_slice(&segment_type.to_le_bytes());
    std::fs::write(path, image).unwrap();
}

/// A stand-in `ld.lld` that appends each invocation's arguments to `capture`,
/// one per line and closed by an `<end>` line, and links by copying `image`
/// to `output`.
#[cfg(unix)]
fn recording_linker(root: &Path, capture: &Path, image: &Path, output: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script = root.join("record-ld.sh");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" '<end>' >> '{}'\ncp '{}' '{}'\n",
            capture.display(),
            image.display(),
            output.display()
        ),
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).unwrap();
    script
}

/// Each recorded invocation's arguments.
#[cfg(unix)]
fn recorded_invocations(capture: &Path) -> Vec<Vec<String>> {
    std::fs::read_to_string(capture)
        .unwrap()
        .split_terminator("<end>\n")
        .map(|invocation| invocation.lines().map(str::to_owned).collect())
        .collect()
}

/// The libraries an invocation names with `-l <name>`.
#[cfg(unix)]
fn named_libraries(arguments: &[String]) -> Vec<&str> {
    arguments
        .windows(2)
        .filter(|window| window[0] == "-l")
        .map(|window| window[1].as_str())
        .collect()
}

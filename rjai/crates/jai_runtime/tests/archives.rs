//! ELF archive membership, freestanding links and Linux startup.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use jai_link::DevelopmentArchives;

const RUNTIME_ARCHIVE_PATH: &str = env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB");

#[test]
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn native_runtime_entry_preserves_caller_state_and_callback_effects() {
    let root = jai_test_support::TestRoot::new("runtime-native-fp-entry");
    let executable = root.join("native-fp-entry");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/native_fp_entry.c");
    let output = Command::new(jai_test_support::require_host_tool("cc"))
        .arg(format!(
            "-DJAI_EXPECTED_RUNTIME_ABI_VERSION={}",
            jai_runtime_abi::RUNTIME_ABI_VERSION
        ))
        .arg(&source)
        .arg(RUNTIME_ARCHIVE_PATH)
        .args(["-lm", "-ldl", "-lpthread", "-o"])
        .arg(&executable)
        .output()
        .expect("compile native runtime floating-point control");
    assert!(
        output.status.success(),
        "native control failed to link:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = Command::new(&executable)
        .output()
        .expect("run native runtime floating-point control");
    assert!(
        output.status.success(),
        "native control failed with {:?}:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn hosted_block_lookup_and_retirement() {
    let root = jai_test_support::TestRoot::new("runtime-hosted-blocks");
    let executable = root.join("hosted-blocks");
    let build = Command::new(jai_test_support::require_host_tool("cc"))
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/hosted_blocks.c"))
        .args(["-O2", "-pthread", "-o"])
        .arg(&executable)
        .output()
        .expect("compile hosted block test");
    assert!(build.status.success(), "{build:?}");
    let run = Command::new(executable)
        .output()
        .expect("run hosted block test");
    assert!(run.status.success(), "{run:?}");
}

fn development_archives(runtime_identity: &'static str) -> DevelopmentArchives {
    DevelopmentArchives {
        runtime: PathBuf::from(RUNTIME_ARCHIVE_PATH),
        runtime_identity: jai_runtime_abi::RuntimeIdentity {
            archive: runtime_identity,
            ..jai_runtime::RUNTIME_IDENTITY
        },
        foreign_support: PathBuf::from(jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH),
        i128_builtins: PathBuf::from(jai_runtime::I128_BUILTINS_ARCHIVE_PATH),
    }
}

fn defined_symbols(archive: &Path) -> String {
    let output = Command::new(jai_test_support::require_host_tool("nm"))
        .args(["-g", "--defined-only"])
        .arg(archive)
        .output()
        .unwrap_or_else(|error| {
            panic!(
                "could not inspect archive {} with nm: {error}",
                archive.display()
            )
        });
    assert!(
        output.status.success(),
        "could not inspect archive {} with nm: {}",
        archive.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn assert_archive_exports(archive: &Path, symbol: &str) {
    let symbols = defined_symbols(archive);
    assert!(
        symbols.split_whitespace().any(|value| value == symbol),
        "{} does not define {symbol}; nm output:\n{symbols}",
        archive.display()
    );
}

fn assert_archive_does_not_export(archive: &Path, symbol: &str) {
    let symbols = defined_symbols(archive);
    assert!(
        !symbols.split_whitespace().any(|value| value == symbol),
        "{} unexpectedly defines {symbol}; nm output:\n{symbols}",
        archive.display()
    );
}

fn assert_archive_has_no_member_starting_with(archive: &Path, prefix: &str) {
    let members = archive_members(archive);
    assert!(
        !members.lines().any(|value| value.starts_with(prefix)),
        "{} unexpectedly contains a {prefix}* member; archive members:\n{members}",
        archive.display()
    );
}

fn archive_members(archive: &Path) -> String {
    let output = Command::new(jai_test_support::require_host_tool("ar"))
        .args(["t"])
        .arg(archive)
        .output()
        .unwrap_or_else(|error| {
            panic!(
                "could not inspect archive {} with ar: {error}",
                archive.display()
            )
        });
    assert!(
        output.status.success(),
        "could not inspect archive {} with ar: {}",
        archive.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn assert_freestanding_archive(archive: &Path) {
    let undefined = Command::new(jai_test_support::require_llvm_tool("llvm-nm"))
        .args(["-u"])
        .arg(archive)
        .output()
        .unwrap();
    assert!(
        undefined.status.success(),
        "could not inspect undefined symbols in {}: {}",
        archive.display(),
        String::from_utf8_lossy(&undefined.stderr)
    );
    let output = String::from_utf8_lossy(&undefined.stdout);
    let symbols = output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.ends_with(':'))
        .collect::<Vec<_>>();
    assert!(
        symbols.is_empty(),
        "{} has an unresolved host closure:\n{}",
        archive.display(),
        symbols.join("\n")
    );
    // Static archives retain local code-section and debug-info relocations
    // until final linking; the caller's standalone probe verifies they resolve.
}

fn link_i128_probe(label: &str, source_text: &str) -> std::process::ExitStatus {
    let scratch = jai_test_support::TestRoot::new(&format!("i128-builtins-{label}"));
    let source = scratch.join("probe.c");
    let object = scratch.join("probe.o");
    let executable = scratch.join("probe");
    // The archive must link into an image with no C runtime at all, so the
    // probe enters through its own `_start`.
    #[cfg(target_arch = "x86_64")]
    let entry = r#"void _start(void) {
        long code = probe();
        __asm__ volatile("syscall" :: "a"(60), "D"(code));
        __builtin_unreachable();
    }"#;
    #[cfg(target_arch = "aarch64")]
    let entry = r#"void _start(void) {
        register long code __asm__("x0") = probe();
        register long exit_number __asm__("x8") = 93;
        __asm__ volatile("svc 0" :: "r"(code), "r"(exit_number));
        __builtin_unreachable();
    }"#;
    std::fs::write(&source, format!("{source_text}\n{entry}\n")).unwrap();
    let mut compiler = Command::new(jai_test_support::require_host_tool("cc"));
    // Kernel entry is not an x86-64 SysV function-call boundary.
    #[cfg(target_arch = "x86_64")]
    compiler.arg("-mstackrealign");
    assert!(
        compiler
            .args(["-c", "-O2", "-ffreestanding", "-fno-stack-protector", "-o"])
            .arg(&object)
            .arg(&source)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::default(),
    );
    plan.startup = Some(jai_link::StartupPlan::new("_start"));
    plan.objects.push(object);
    jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_development_archives(development_archives(jai_runtime::RUNTIME_ARCHIVE_IDENTITY))
        .link(&plan)
        .unwrap_or_else(|error| panic!("{label}: freestanding i128 probe did not link through the native archive plan: {error:?}"));
    let headers = Command::new(jai_test_support::require_llvm_tool("llvm-readelf"))
        .args(["-l"])
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        headers.status.success() && !String::from_utf8_lossy(&headers.stdout).contains("INTERP"),
        "{label}: freestanding i128 executable has a dynamic interpreter"
    );
    Command::new(&executable).status().unwrap()
}

#[test]
fn default_allocator_negative_resize_releases_the_exact_native_block() {
    jai_test_support::require_host_tools(&["cc"]);
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let scratch = jai_test_support::TestRoot::new("default-allocator-resize-release");
    let source = scratch.join("probe.c");
    let object = scratch.join("probe.o");
    let executable = scratch.join("probe");
    std::fs::write(
        &source,
        r#"
#include <stddef.h>
#include <stdint.h>

static size_t free_calls;
static void *freed_memory;

void __real_mi_free(void *memory);
void __wrap_mi_free(void *memory) {
    free_calls += 1;
    freed_memory = memory;
    __real_mi_free(memory);
}

void *jai_runtime_default_allocator_proc(
    int64_t mode, int64_t size, int64_t old_size, void *old_memory, void *data);

int main(void) {
    for (int64_t size_index = 0; size_index < 2; ++size_index) {
        int64_t size = size_index == 0 ? 0 : INT64_MIN;
        void *memory = jai_runtime_default_allocator_proc(0, 32, 0, 0, 0);
        if (!memory) return 1 + (int)size_index;
        free_calls = 0;
        freed_memory = 0;
        if (jai_runtime_default_allocator_proc(1, size, 32, memory, 0)) {
            return 3 + (int)size_index;
        }
        if (free_calls != 1 || freed_memory != memory) return 5 + (int)size_index;
    }
    return 0;
}
"#,
    )
    .unwrap();
    assert!(
        Command::new(jai_test_support::require_host_tool("cc"))
            .args(["-c", "-O2", "-fno-stack-protector", "-o"])
            .arg(&object)
            .arg(&source)
            .status()
            .unwrap()
            .success()
    );

    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::default(),
    );
    plan.startup = Some(jai_link::StartupPlan::c_runtime());
    plan.objects.push(object);
    plan.raw_args.push("--wrap=mi_free".into());
    jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_development_archives(development_archives(jai_runtime::RUNTIME_ARCHIVE_IDENTITY))
        .link(&plan)
        .expect("link allocator release oracle against the runtime archive");

    let status = Command::new(&executable).status().unwrap();
    assert_eq!(
        status.code(),
        Some(0),
        "negative RESIZE must call mi_free once with the old pointer; got {status}"
    );
}

#[test]
fn i128_builtins_are_freestanding_and_follow_sysv_arithmetic_abi() {
    jai_test_support::require_host_tools(&["cc", "nm"]);
    jai_test_support::require_llvm_tools(&["ld.lld", "llvm-nm", "llvm-readelf"]);
    let archive = Path::new(jai_runtime::I128_BUILTINS_ARCHIVE_PATH);
    for symbol in ["__divti3", "__udivti3", "__modti3", "__umodti3"] {
        assert_archive_exports(archive, symbol);
    }
    assert_freestanding_archive(archive);
    let status = link_i128_probe(
        "semantics",
        r#"
typedef unsigned __int128 u128; typedef __int128 s128;
extern u128 __udivti3(u128, u128); extern u128 __umodti3(u128, u128); extern s128 __divti3(s128, s128); extern s128 __modti3(s128, s128);
int probe(void) { u128 wide = (u128)1 << 64, high = (u128)1 << 100; s128 minimum = (s128)((u128)1 << 127);
if (__udivti3(wide, 3) != (u128)0x5555555555555555ULL || __umodti3(wide, 3) != 1) return 1;
if (__udivti3(high, wide) != ((u128)1 << 36) || __umodti3(high, wide) != 0) return 2;
if (__divti3(7, -3) != -2 || __modti3(7, -3) != 1) return 3; if (__divti3(-7, 3) != -2 || __modti3(-7, 3) != -1) return 4;
if (__divti3(-7, -3) != 2 || __modti3(-7, -3) != -1) return 5; if (__divti3(minimum, -1) != minimum || __modti3(minimum, -1) != 0) return 6; return 0; }
"#,
    );
    assert!(
        status.success(),
        "freestanding i128 ABI/semantics probe failed: {status}"
    );
}

#[test]
fn i128_builtins_divide_by_zero_raises_sigfpe() {
    jai_test_support::require_host_tools(&["cc"]);
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let status = link_i128_probe(
        "zero",
        "typedef unsigned __int128 u128; extern u128 __udivti3(u128, u128); int probe(void) { return (int)__udivti3(1, 0); }",
    );
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(libc::SIGFPE),
        "i128 division by zero must raise SIGFPE, got {status}"
    );
}

#[test]
fn archives_define_the_symbols_they_own() {
    jai_test_support::require_host_tools(&["cc", "ar", "nm"]);
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let runtime = Path::new(RUNTIME_ARCHIVE_PATH);
    let foreign_support = Path::new(jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH);
    let i128_builtins = Path::new(jai_runtime::I128_BUILTINS_ARCHIVE_PATH);

    assert_archive_exports(
        runtime,
        &format!(
            "jai_runtime_archive_identity_{}",
            jai_runtime::RUNTIME_ARCHIVE_IDENTITY
        ),
    );
    assert_archive_exports(
        runtime,
        &format!(
            "jai_runtime_source_identity_{}",
            jai_runtime::RUNTIME_SOURCE_IDENTITY
        ),
    );
    for symbol in [
        "jai_runtime_default_allocator_proc",
        "jai_runtime_hosted_argc",
        "jai_runtime_hosted_argv",
        "jai_runtime_thread_group_slot",
        "jai_runtime_channel_listen",
        "jai_runtime_channel_connect",
        "jai_runtime_channel_step",
        "jai_runtime_channel_alive",
        "jai_runtime_channel_reset",
        "jai_runtime_channel_close",
    ] {
        assert_archive_exports(runtime, symbol);
        assert_archive_does_not_export(foreign_support, symbol);
    }
    // The C support objects stay out of the Rust staticlib so a freestanding
    // image can take either without the other.
    assert_archive_has_no_member_starting_with(runtime, "foreign_support.o");
    assert_archive_has_no_member_starting_with(runtime, "i128_builtins.o");
    // The runtime is `no_std`, so no copy of std rides along in it.
    assert_archive_has_no_member_starting_with(runtime, "std-");
    for symbol in ["__divti3", "__udivti3", "__modti3", "__umodti3"] {
        assert_archive_exports(i128_builtins, symbol);
    }

    let scratch = jai_test_support::TestRoot::new("runtime-archive-owners");
    for (archive, symbol) in [
        (runtime, "jai_runtime_default_allocator_proc"),
        (foreign_support, "__jai_write_bytes"),
        (i128_builtins, "__udivti3"),
    ] {
        let source = scratch.join(format!("{symbol}.c"));
        let object = scratch.join(format!("{symbol}.o"));
        let linked = scratch.join(format!("{symbol}.linked.o"));
        std::fs::write(
            &source,
            format!("extern void {symbol}(void); void probe(void) {{ {symbol}(); }}\n"),
        )
        .unwrap();
        assert!(
            Command::new(jai_test_support::require_host_tool("cc"))
                .args(["-c", "-ffreestanding", "-o"])
                .arg(&object)
                .arg(&source)
                .status()
                .unwrap()
                .success()
        );
        let output = Command::new(jai_test_support::require_llvm_tool("ld.lld"))
            .args(["-r", "-o"])
            .arg(&linked)
            .arg(&object)
            .arg(archive)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "a probe referencing {symbol} did not link against {}\n{}",
            archive.display(),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn linker_rejects_archive_with_mismatched_runtime_identity() {
    jai_test_support::require_host_tools(&["cc"]);
    let scratch = jai_test_support::TestRoot::new("runtime-archive-identity-mismatch");
    let source = scratch.join("probe.c");
    let object = scratch.join("probe.o");
    std::fs::write(&source, "extern void jai_runtime_hosted_argc(void); void probe(void) { jai_runtime_hosted_argc(); }\n").unwrap();
    assert!(
        Command::new(jai_test_support::require_host_tool("cc"))
            .args(["-c", "-ffreestanding", "-o"])
            .arg(&object)
            .arg(&source)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        scratch.join("probe"),
        jai_semantic_model::FrozenTarget::default(),
    );
    plan.objects.push(object);
    let error = jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_development_archives(development_archives("deliberately-stale-runtime-identity"))
        .link(&plan)
        .unwrap_err();
    assert!(
        matches!(error, jai_link::LinkError::RuntimeArchiveIdentity { ref archive, ref expected, ref actual }
        if archive == Path::new(RUNTIME_ARCHIVE_PATH)
            && expected == "deliberately-stale-runtime-identity"
            && actual.as_deref() == Some(jai_runtime::RUNTIME_ARCHIVE_IDENTITY)),
        "unexpected link result: {error:?}"
    );
}

#[test]
fn foreign_support_archive_exports_only_the_product_writer() {
    let defined: BTreeSet<String> =
        defined_symbols(Path::new(jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH))
            .lines()
            .filter_map(
                |line| match line.split_whitespace().collect::<Vec<_>>()[..] {
                    [_, _, name] => Some(name.to_owned()),
                    _ => None,
                },
            )
            .collect();
    assert_eq!(defined, BTreeSet::from(["__jai_write_bytes".to_owned()]));
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn foreign_support_archive_links_and_runs_a_basic_free_program() {
    jai_test_support::require_host_tools(&["cc", "nm"]);
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let root = jai_test_support::TestRoot::new("runtime-foreign-support-basic-free");
    let source = root.join("probe.s");
    let object = root.join("probe.o");
    let executable = root.join("probe");
    std::fs::write(
        &source,
        r#"
.text
.globl _start
.type _start,@function
_start:
    mov $1, %rdi
    lea .Lmessage(%rip), %rsi
    mov $(.Lmessage_end-.Lmessage), %rdx
    call __jai_write_bytes
    cmp $(.Lmessage_end-.Lmessage), %rax
    jne .Lfail
    xor %edi, %edi
    jmp .Lexit
.Lfail:
    mov $1, %edi
.Lexit:
    mov $60, %eax
    syscall
.Lmessage:
    .ascii "basic-free-native-output\n"
.Lmessage_end:
.size _start, .-_start
"#,
    )
    .unwrap();
    let assembled = Command::new(jai_test_support::require_host_tool("cc"))
        .args(["-c", "-ffreestanding", "-o"])
        .arg(&object)
        .arg(&source)
        .output()
        .unwrap();
    assert!(
        assembled.status.success(),
        "could not assemble the Basic-free writer probe: {}",
        String::from_utf8_lossy(&assembled.stderr)
    );

    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object);
    plan.startup = Some(jai_link::StartupPlan::new("_start"));
    jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_development_archives(development_archives(jai_runtime::RUNTIME_ARCHIVE_IDENTITY))
        .link(&plan)
        .expect("link the Basic-free writer probe against the selected archives");

    let output = Command::new(&executable).output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "Basic-free writer probe failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"basic-free-native-output\n");
    assert!(
        defined_symbols(&executable)
            .lines()
            .any(|line| line.ends_with("__jai_write_bytes")),
        "linked Basic-free program did not contain __jai_write_bytes"
    );
}

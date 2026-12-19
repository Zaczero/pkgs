#![forbid(unsafe_code)]
#![allow(clippy::disallowed_methods, reason = "test fixture path assertions")]

//! Execution-seam fixtures produced by Clang, independent of Jai's ABI planner.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use jai_driver_test_support::native::{
    NativeChildCause, NativeChildOperation, run_child_with_timeout_named,
    run_command_builder_with_timeout, spawn_native_child,
};
use jai_link::{Aarch64Environment, DevelopmentArchives, ExecutionHost, ExecutionOptions};
use jai_test_support::TestRoot;

enum Linkage {
    Static,
    Dynamic,
}

// Match tools/setup-aarch64.py without changing native Clang fixtures.
fn aarch64_clang() -> Command {
    let compiler = ["JAI_CLANG", "JAI_AARCH64_CLANG"]
        .into_iter()
        .filter_map(std::env::var_os)
        .find(|value| !value.is_empty())
        .unwrap_or_else(|| "clang".into());
    Command::new(jai_test_support::resolve_external_tool(compiler).unwrap())
}

fn build_fixture(root: &Path, linkage: Linkage) -> PathBuf {
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/aarch64-environment");
    assert!(
        sdk.join("sysroot/lib/ld-linux-aarch64.so.1").is_file(),
        "AArch64 SDK missing at {}; run tools/setup-aarch64.sh (set JAI_CLANG to an unwrapped Clang if its probe rejects host headers)",
        sdk.display()
    );
    let source = root.join("execution.c");
    let code = match linkage {
        Linkage::Static => {
            r#"
typedef unsigned long Word;
static long syscall3(long number, long first, long second, long third) {
    register long x8 __asm__("x8") = number;
    register long x0 __asm__("x0") = first;
    register long x1 __asm__("x1") = second;
    register long x2 __asm__("x2") = third;
    __asm__ volatile("svc #0" : "+r"(x0) : "r"(x8), "r"(x1), "r"(x2) : "memory", "cc");
    return x0;
}
static void write_text(int fd, const char *text) {
    Word count = 0;
    while (text[count]) count++;
    syscall3(64, fd, (long)text, count);
}
__attribute__((noreturn)) void entry(Word *stack) {
    Word argc = stack[0];
    char **argv = (char **)(stack + 1);
    char digit[2] = {(char)('0' + argc), 0};
    write_text(1, "static-fixture argc=");
    write_text(1, digit);
    write_text(1, " arg=");
    write_text(1, argc > 1 ? argv[1] : "-");
    write_text(1, " ptr=8\n");
    write_text(2, "guest-stderr-43\n");
    syscall3(93, 7, 0, 0);
    __builtin_unreachable();
}
__attribute__((naked, noreturn)) void _start(void) {
    __asm__ volatile("mov x0, sp\nb entry");
}
"#
        },
        Linkage::Dynamic => {
            r#"
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static _Thread_local int tls = 91;
static pthread_barrier_t ready;
static void *park(void *unused) {
    (void)unused;
    tls = 37;
    pthread_barrier_wait(&ready);
    for (;;) pause();
}
int main(int argc, char **argv) {
    if (argc > 1 && !strcmp(argv[1], "signal")) {
        raise(SIGTERM);
        return 99;
    }
    if (argc > 1 && !strcmp(argv[1], "hang")) {
        int pipefd[2];
        if (pipe(pipefd)) return 21;
        pid_t child = fork();
        if (child < 0) return 22;
        if (!child) {
            close(pipefd[0]);
            if (write(pipefd[1], "r", 1) != 1) return 23;
            for (;;) pause();
        }
        close(pipefd[1]);
        char byte;
        if (read(pipefd[0], &byte, 1) != 1) return 24;
        close(pipefd[0]);
        pthread_barrier_init(&ready, NULL, 2);
        pthread_t thread;
        if (pthread_create(&thread, NULL, park, NULL)) return 25;
        pthread_barrier_wait(&ready);
        FILE *pids = fopen(argv[2], "w");
        if (!pids) return 26;
        fprintf(pids, "%d %d\n", (int)getpid(), (int)child);
        fclose(pids);
        for (;;) pause();
    }
    if (argc > 1 && !strcmp(argv[1], "flood")) {
        char block[4096];
        memset(block, 'x', sizeof(block));
        for (;;) {
            if (write(1, block, sizeof(block)) < 0) return 27;
        }
    }
    char *memory = malloc(17);
    if (!memory) return 28;
    strcpy(memory, "allocation-ok");
    printf("fixture argc=%d arg=%s ptr=%zu tls=%d %s\n",
           argc, argc > 1 ? argv[1] : "-", sizeof(void *), tls, memory);
    free(memory);
    fputs("guest-stderr-43\n", stderr);
    return 7;
}
"#
        },
    };
    std::fs::write(&source, code).unwrap();
    let program = root.join("program with spaces");
    let sysroot = sdk.join("sysroot");
    let mut clang = aarch64_clang();
    clang
        .arg("--target=aarch64-unknown-linux-gnu")
        .arg(format!("--sysroot={}", sysroot.display()))
        .arg(format!("--gcc-toolchain={}", sysroot.join("usr").display()))
        .args(["-fuse-ld=lld", "-O0", "-g"]);
    match linkage {
        Linkage::Static => {
            clang.args(["-nostdlib", "-static", "-fno-stack-protector"]);
        },
        Linkage::Dynamic => {
            clang.args([
                "-pthread",
                "-Wl,--dynamic-linker=/lib/ld-linux-aarch64.so.1",
            ]);
        },
    }
    clang.arg(&source).arg("-o").arg(&program);
    let output = run_command_builder_with_timeout(
        &mut clang,
        Duration::from_secs(20),
        "aarch64-fixture-clang",
    )
    .unwrap();
    assert!(
        output.status.success(),
        "AArch64 fixture compiler failed; set JAI_CLANG to an unwrapped AArch64-capable Clang: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    program
}

fn execution_command(program: &Path) -> std::process::Command {
    jai_link::execution_command(program, &compiler_distribution()).unwrap()
}

fn compiler_distribution() -> jai_base::CompilerDistribution {
    let executable = std::env::current_exe().expect("test executable path");
    jai_base::CompilerDistribution::from_executable(&executable)
        .expect("development compiler distribution")
}

fn build_aarch64_runtime_probe(root: &Path, source: &str, hosted: bool) -> PathBuf {
    let distribution = compiler_distribution();
    let environment = Aarch64Environment::resolve(&distribution)
        .expect("setup-aarch64.sh publishes the target runtime before these controls");
    let headers = environment
        .headers
        .as_ref()
        .expect("development SDK records its immutable target headers");
    let source_path = root.join("runtime-probe.c");
    let object = root.join("runtime-probe.o");
    let executable = root.join("runtime-probe");
    std::fs::write(&source_path, source).unwrap();
    let mut command = aarch64_clang();
    command
        .arg("--target=aarch64-unknown-linux-gnu")
        .arg(format!("--sysroot={}", environment.sysroot.display()))
        .arg(format!(
            "--gcc-toolchain={}",
            environment.sysroot.join("usr").display()
        ))
        .arg("-isystem")
        .arg(headers)
        .args(["-O0", "-g", "-fno-stack-protector", "-c"])
        .arg(&source_path)
        .arg("-o")
        .arg(&object);
    if hosted {
        command.arg("-pthread");
    } else {
        command.args(["-ffreestanding", "-fno-builtin"]);
    }
    let output = run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(30),
        "aarch64-runtime-probe-clang",
    )
    .expect("spawn AArch64 target C compiler");
    assert!(
        output.status.success(),
        "AArch64 target C compilation failed; use the unwrapped Clang from SDK setup: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let development_archives = DevelopmentArchives {
        runtime: jai_driver::RUNTIME_ARCHIVE_PATH.into(),
        runtime_identity: jai_runtime::RUNTIME_IDENTITY,
        foreign_support: jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH.into(),
        i128_builtins: jai_runtime::I128_BUILTINS_ARCHIVE_PATH.into(),
    };
    let linker = jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_distribution_archives(&distribution, development_archives);
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxArm64),
    );
    plan.startup = Some(if hosted {
        jai_link::StartupPlan::c_runtime()
    } else {
        jai_link::StartupPlan::new("_start")
    });
    plan.objects.push(object);
    linker
        .link(&plan)
        .unwrap_or_else(|error| panic!("link AArch64 runtime probe: {error:?}"));
    executable
}

#[test]
fn static_arm_execution_preserves_arguments_streams_and_nonzero_status() {
    let root = TestRoot::new("arm-static-command");
    let program = build_fixture(root.path(), Linkage::Static);
    let mut options = ExecutionOptions::capture();
    options.managed_qemu = Some(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/aarch64-environment/bin/qemu-aarch64"),
    );
    options.aarch64_sysroot = Some(root.join("deliberately-absent"));
    let host = ExecutionHost::resolve_with(&program, &options).unwrap();
    let output = run_command_builder_with_timeout(
        host.command(&program)
            .args(["argument with spaces", "second"]),
        Duration::from_secs(10),
        "arm-static-command",
    )
    .unwrap();
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(
        output.stdout,
        b"static-fixture argc=3 arg=argument with spaces ptr=8\n"
    );
    assert_eq!(output.stderr, b"guest-stderr-43\n");
}

#[test]
fn aarch64_runtime_receipt_matches_current_checkout_sources() {
    let distribution = compiler_distribution();
    let environment = Aarch64Environment::resolve(&distribution)
        .expect("setup-aarch64.sh publishes a current source-hashed runtime set");
    assert!(environment.runtime.runtime.is_file());
    assert!(environment.runtime.foreign_support.is_file());
    assert!(environment.runtime.i128_builtins.is_file());
    assert!(
        environment
            .sysroot
            .join("lib/ld-linux-aarch64.so.1")
            .is_file()
    );
}

#[test]
fn aarch64_static_i128_divide_by_zero_is_observed_as_sigfpe() {
    use std::os::unix::process::ExitStatusExt;

    let root = TestRoot::new("aarch64-static-i128-zero-divisor");
    let program = build_aarch64_runtime_probe(
        root.path(),
        r#"
typedef unsigned __int128 u128;
extern u128 __udivti3(u128 dividend, u128 divisor);

__attribute__((noreturn)) void _start(void) {
    volatile u128 dividend = 1;
    volatile u128 divisor = 0;
    (void)__udivti3(dividend, divisor);
    register long x0 __asm__("x0") = 0;
    register long x8 __asm__("x8") = 94;
    __asm__ volatile("svc 0" : : "r"(x0), "r"(x8) : "memory", "cc");
    __builtin_unreachable();
}
"#,
        false,
    );
    let mut command = execution_command(&program);
    command.current_dir(root.path());
    let output = run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(10),
        "aarch64-static-i128-zero-divisor",
    )
    .unwrap();
    assert_eq!(
        output.status.signal(),
        Some(8),
        "default AArch64 division-by-zero must terminate with SIGFPE, got {}",
        output.status
    );
}

#[test]
fn aarch64_hosted_runtime_archives_support_allocator_threads_i128_and_sigfpe() {
    let root = TestRoot::new("aarch64-hosted-runtime-archives");
    let program = build_aarch64_runtime_probe(
        root.path(),
        r#"
#include <pthread.h>
#include <stdint.h>

typedef unsigned __int128 u128;
extern uint32_t jai_runtime_abi_version(void);
extern void *jai_runtime_default_allocator_proc(
    int64_t mode, int64_t size, int64_t old_size, void *old_memory, void *data);
extern int64_t __jai_write_bytes(int64_t fd, const uint8_t *data, int64_t count);
extern u128 __udivti3(u128 dividend, u128 divisor);
extern u128 __umodti3(u128 dividend, u128 divisor);

static _Thread_local int tls_value = 91;
static void *thread_value(void *unused) {
    (void)unused;
    if (tls_value != 91) return (void *)(uintptr_t)1;
    tls_value = 37;
    return (void *)(uintptr_t)0;
}

int main(void) {
    if (jai_runtime_abi_version() != 1) return 1;
    uint8_t *memory = jai_runtime_default_allocator_proc(0, 64, 0, 0, 0);
    if (!memory) return 2;
    memory[0] = 0x5a;
    if (memory[0] != 0x5a) return 3;
    if (jai_runtime_default_allocator_proc(2, 0, 64, memory, 0)) return 4;

    pthread_t thread;
    if (pthread_create(&thread, 0, thread_value, 0)) return 5;
    void *result;
    if (pthread_join(thread, &result)) return 6;
    if ((uintptr_t)result != 0 || tls_value != 91) return 7;

    u128 dividend = ((u128)1 << 100) + 12345;
    u128 quotient = ((u128)0x214d0214 << 64) | (u128)0xd0214d0214d021b1ULL;
    if (__udivti3(dividend, 123) != quotient) return 8;
    if (__umodti3(dividend, 123) != 46) return 9;

    static const uint8_t message[] = "aarch64-runtime:43\n";
    void *second = jai_runtime_default_allocator_proc(0, 16, 0, 0, 0);
    if (!second) return 10;
    if (jai_runtime_default_allocator_proc(2, 0, 16, second, 0)) return 11;
    if (__jai_write_bytes(1, message, sizeof(message) - 1) != (int64_t)sizeof(message) - 1) return 13;
    return 0;
}
"#,
        true,
    );
    let mut command = execution_command(&program);
    let output = run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(10),
        "aarch64-hosted-runtime-archives",
    )
    .unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", output.status);
    assert_eq!(output.stdout, b"aarch64-runtime:43\n");
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
}

#[test]
fn aarch64_hosted_i128_zero_divisor_has_signal_and_nonreturning_fallback() {
    use std::os::unix::process::ExitStatusExt;

    let root = TestRoot::new("aarch64-hosted-i128-zero-divisor");
    let program = build_aarch64_runtime_probe(
        root.path(),
        r#"
#include <signal.h>
#include <stdint.h>
#include <string.h>

typedef unsigned __int128 u128;
typedef __int128 s128;
extern u128 __udivti3(u128 dividend, u128 divisor);
extern u128 __umodti3(u128 dividend, u128 divisor);
extern s128 __divti3(s128 dividend, s128 divisor);
extern s128 __modti3(s128 dividend, s128 divisor);

static void returning_handler(int signal_number) {
    (void)signal_number;
}

int main(int argc, char **argv) {
    if (argc != 3) return 40;
    if (!strcmp(argv[2], "ignored")) {
        if (signal(SIGFPE, SIG_IGN) == SIG_ERR) return 41;
    } else if (!strcmp(argv[2], "blocked")) {
        sigset_t blocked;
        if (sigemptyset(&blocked) || sigaddset(&blocked, SIGFPE) ||
            sigprocmask(SIG_BLOCK, &blocked, 0)) return 42;
    } else if (!strcmp(argv[2], "handler")) {
        if (signal(SIGFPE, returning_handler) == SIG_ERR) return 43;
    } else if (strcmp(argv[2], "default")) {
        return 44;
    }

    volatile u128 unsigned_dividend = 1;
    volatile u128 unsigned_divisor = 0;
    volatile s128 signed_dividend = 1;
    volatile s128 signed_divisor = 0;
    if (!strcmp(argv[1], "udiv"))
        (void)__udivti3(unsigned_dividend, unsigned_divisor);
    else if (!strcmp(argv[1], "umod"))
        (void)__umodti3(unsigned_dividend, unsigned_divisor);
    else if (!strcmp(argv[1], "sdiv"))
        (void)__divti3(signed_dividend, signed_divisor);
    else if (!strcmp(argv[1], "smod"))
        (void)__modti3(signed_dividend, signed_divisor);
    else
        return 45;
    return 46;
}
"#,
        true,
    );

    for operation in ["udiv", "umod", "sdiv", "smod"] {
        for disposition in ["default", "ignored", "blocked", "handler"] {
            let mut command = execution_command(&program);
            command
                .current_dir(root.path())
                .arg(operation)
                .arg(disposition);
            let output = run_command_builder_with_timeout(
                &mut command,
                Duration::from_secs(10),
                "aarch64-hosted-i128-zero-divisor",
            )
            .unwrap();
            match disposition {
                "default" => assert_eq!(
                    output.status.signal(),
                    Some(8),
                    "{operation} with default disposition must terminate with SIGFPE, got {}",
                    output.status
                ),
                _ => assert_eq!(
                    output.status.code(),
                    Some(1),
                    "{operation} with {disposition} disposition must use exit_group(1), got {}",
                    output.status
                ),
            }
        }
    }
}

#[test]
fn dynamic_arm_execution_uses_child_local_managed_sysroot() {
    let root = TestRoot::new("arm-dynamic-command");
    let program = build_fixture(root.path(), Linkage::Dynamic);
    let mut command = execution_command(&program);
    assert_eq!(
        command.get_envs().count(),
        0,
        "target libraries must not change the QEMU host environment"
    );
    let output = run_command_builder_with_timeout(
        command.arg("dynamic-ok"),
        Duration::from_secs(10),
        "arm-dynamic-command",
    )
    .unwrap();
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(
        output.stdout,
        b"fixture argc=2 arg=dynamic-ok ptr=8 tls=91 allocation-ok\n"
    );
    assert_eq!(output.stderr, b"guest-stderr-43\n");
}

#[test]
fn arm_guest_signal_remains_a_signal_at_capture_boundary() {
    use std::os::unix::process::ExitStatusExt;
    let root = TestRoot::new("arm-command-signal");
    let program = build_fixture(root.path(), Linkage::Dynamic);
    let output = run_command_builder_with_timeout(
        execution_command(&program).arg("signal"),
        Duration::from_secs(10),
        "arm-command-signal",
    )
    .unwrap();
    assert_eq!(output.status.signal(), Some(15));
    assert_eq!(output.status.code(), None);
}

#[test]
fn hung_arm_threads_and_descendants_are_reaped_by_bounded_capture() {
    let root = TestRoot::new("arm-command-hang");
    let program = build_fixture(root.path(), Linkage::Dynamic);
    let pids = root.join("guest-pids");
    let mut command = execution_command(&program);
    command
        .arg("hang")
        .arg(&pids)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let child = spawn_native_child(&mut command).unwrap();
    let pid = child.fixture_pid().unwrap();
    let error = run_child_with_timeout_named(child, Duration::from_secs(10), "arm-command-hang")
        .unwrap_err();
    assert!(
        matches!(error.cause(), NativeChildCause::TimedOut { .. }),
        "{error}"
    );
    assert!(error.cleanup().is_empty(), "{error}");
    let guest_pids = std::fs::read_to_string(pids)
        .expect("guest reached hang after creating a thread and child");
    for guest_pid in guest_pids.split_whitespace() {
        assert!(
            !Path::new("/proc").join(guest_pid).exists(),
            "guest process {guest_pid} survived capture cleanup"
        );
    }
    assert!(
        !Path::new("/proc").join(pid.to_string()).exists(),
        "runner survived capture cleanup"
    );
}

#[test]
fn arm_output_flood_remains_bounded_by_capture() {
    let root = TestRoot::new("arm-command-flood");
    let program = build_fixture(root.path(), Linkage::Dynamic);
    let error = run_command_builder_with_timeout(
        execution_command(&program).arg("flood"),
        Duration::from_secs(10),
        "arm-command-flood",
    )
    .unwrap_err();
    assert!(
        matches!(error.cause(), NativeChildCause::OutputLimitExceeded { .. }),
        "{error}"
    );
    assert!(error.cleanup().is_empty(), "{error}");
}

#[test]
#[cfg(target_arch = "x86_64")]
fn failing_runner_status_and_stderr_are_not_spawn_failures() {
    use std::os::unix::fs::PermissionsExt;
    let root = TestRoot::new("arm-runner-failure");
    let program = build_fixture(root.path(), Linkage::Static);
    let runner = root.join("failing-qemu");
    std::fs::write(
        &runner,
        b"#!/bin/sh\nprintf 'runner-failed-31\\n' >&2\nexit 31\n",
    )
    .unwrap();
    std::fs::set_permissions(&runner, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut options = ExecutionOptions::capture();
    options.qemu_aarch64 = Some(runner.clone().into_os_string());
    let host = ExecutionHost::resolve_with(&program, &options).unwrap();
    let output = run_command_builder_with_timeout(
        &mut host.command(&program),
        Duration::from_secs(10),
        "failing-qemu",
    )
    .unwrap();
    assert_eq!(output.status.code(), Some(31));
    assert_eq!(output.stderr, b"runner-failed-31\n");
    std::fs::remove_file(runner).unwrap();
    let error = run_command_builder_with_timeout(
        &mut host.command(&program),
        Duration::from_secs(10),
        "deleted-qemu",
    )
    .unwrap_err();
    assert_eq!(error.operation(), NativeChildOperation::Spawn);
    assert_eq!(error.io_error_kind(), Some(std::io::ErrorKind::NotFound));
}

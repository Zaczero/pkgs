#![forbid(unsafe_code)]

use std::process::Command;
use std::time::Duration;

use jai_driver_test_support::native::run_command_builder_with_timeout;
use jai_driver_test_support::native::wasm_host::{ExecutionHost, WasmHostImports, WasmHostMemory};

fn tool(command: &mut Command) {
    let output =
        run_command_builder_with_timeout(command, Duration::from_secs(15), "wasm-fixture-tool")
            .unwrap();
    assert!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn memory64_hosts_observe_stdout_debug_return_and_scalar_result() {
    let root = jai_test_support::TestRoot::new("memory64-hosts");
    let ir = root.join("host.ll");
    let object = root.join("host.o");
    let module = root.join("host.wasm");
    let provider = root.join("env.wat");
    std::fs::write(&ir, include_str!("wasm_host/host.ll")).unwrap();
    std::fs::write(&provider, include_str!("wasm_host/env.wat")).unwrap();
    tool(
        Command::new("llc")
            .args(["-mtriple=wasm64-unknown-unknown", "-filetype=obj"])
            .arg(&ir)
            .arg("-o")
            .arg(&object),
    );
    tool(
        Command::new("wasm-ld")
            .args([
                "-mwasm64",
                "--no-entry",
                "--export=run",
                "--export=trap",
                "--export=exit_with_status",
                "--export=overwrite_after_write",
                "--import-memory",
            ])
            .arg(&object)
            .arg("-o")
            .arg(&module),
    );
    for host in [ExecutionHost::Node, ExecutionHost::Wasmtime] {
        let execution = host
            .run_i64_export(
                &module,
                "run",
                &[21],
                &WasmHostImports {
                    memory: WasmHostMemory::Imported { initial_pages: 4 },
                    wasmtime_preload: Some(&provider),
                },
                root.path(),
            )
            .unwrap();
        assert_eq!(execution.stdout, b"wasm64 host\n43\n", "{host:?}");
        assert!(
            String::from_utf8_lossy(&execution.stderr).contains("error stream\n"),
            "{host:?}: {:?}",
            execution.stderr
        );
        let trap = host
            .run_i64_export(
                &module,
                "trap",
                &[],
                &WasmHostImports {
                    memory: WasmHostMemory::Imported { initial_pages: 4 },
                    wasmtime_preload: Some(&provider),
                },
                root.path(),
            )
            .unwrap_err();
        assert!(trap.contains("unreachable"), "{host:?}: {trap}");
        let clean_exit = host
            .run_i64_export(
                &module,
                "exit_with_status",
                &[0],
                &WasmHostImports {
                    memory: WasmHostMemory::Imported { initial_pages: 4 },
                    wasmtime_preload: Some(&provider),
                },
                root.path(),
            )
            .unwrap();
        assert!(clean_exit.stdout.is_empty(), "{host:?}");
        let failed_exit = host
            .run_i64_export(
                &module,
                "exit_with_status",
                &[7],
                &WasmHostImports {
                    memory: WasmHostMemory::Imported { initial_pages: 4 },
                    wasmtime_preload: Some(&provider),
                },
                root.path(),
            )
            .unwrap_err();
        assert!(
            failed_exit.contains("exit status: 7"),
            "{host:?}: {failed_exit}"
        );
        let snapshot = host
            .run_i64_export(
                &module,
                "overwrite_after_write",
                &[],
                &WasmHostImports {
                    memory: WasmHostMemory::Imported { initial_pages: 4 },
                    wasmtime_preload: Some(&provider),
                },
                root.path(),
            )
            .unwrap();
        assert_eq!(snapshot.stdout.len(), 131075, "{host:?}");
        assert_eq!(&snapshot.stdout[131072..], b"17\n", "{host:?}");
        assert!(
            snapshot.stdout[..131072].iter().all(|byte| *byte == b'A'),
            "{host:?}: output retained a mutable guest-memory view"
        );
    }
    let missing_import = ExecutionHost::Wasmtime
        .run_i64_export(
            &module,
            "run",
            &[21],
            &WasmHostImports {
                memory: WasmHostMemory::Imported { initial_pages: 3 },
                wasmtime_preload: None,
            },
            root.path(),
        )
        .unwrap_err();
    assert!(missing_import.contains("env::"), "{missing_import}");
}

#[test]
fn custom_wasm_link_can_supply_the_selected_heap_provider() {
    let root = jai_test_support::TestRoot::new("wasm64-external-heap-provider");
    let guest_ir = root.join("guest.ll");
    let guest_object = root.join("guest.o");
    let shared_environment = root.join("env-shared.wat");
    std::fs::write(
        &shared_environment,
        include_str!("wasm_host/env_shared.wat"),
    )
    .unwrap();
    std::fs::write(
        &guest_ir,
        r#"target triple = "wasm64-unknown-unknown"
declare void @__jai_wasm_heap_lock()
declare void @__jai_wasm_heap_unlock()
define i64 @run() {
  call void @__jai_wasm_heap_lock()
  call void @__jai_wasm_heap_unlock()
  ret i64 42
}
"#,
    )
    .unwrap();
    for (name, source, memory) in [
        (
            "single",
            include_str!("../../../modules/Default_Allocator/wasm_heap_single.ll"),
            WasmHostMemory::ModuleOwned,
        ),
        (
            "shared",
            include_str!("../../../modules/Default_Allocator/wasm_heap_shared.ll"),
            WasmHostMemory::Shared {
                initial_pages: 4,
                maximum_pages: 8,
            },
        ),
    ] {
        let shared = matches!(memory, WasmHostMemory::Shared { .. });
        let mut compiler = Command::new("llc");
        compiler.arg("-mtriple=wasm64-unknown-unknown");
        if shared {
            compiler.arg("-mattr=+atomics,+bulk-memory");
        }
        tool(
            compiler
                .arg("-filetype=obj")
                .arg(&guest_ir)
                .arg("-o")
                .arg(&guest_object),
        );
        let provider_ir = root.join(format!("{name}.ll"));
        let provider_object = root.join(format!("{name}.o"));
        let module = root.join(format!("{name}.wasm"));
        std::fs::write(&provider_ir, source).unwrap();
        let mut compiler = Command::new("llc");
        compiler.arg("-mtriple=wasm64-unknown-unknown");
        if shared {
            compiler.arg("-mattr=+atomics,+bulk-memory");
        }
        tool(
            compiler
                .arg("-filetype=obj")
                .arg(&provider_ir)
                .arg("-o")
                .arg(&provider_object),
        );
        let mut linker = Command::new("wasm-ld");
        linker.args(["-mwasm64", "--no-entry", "--export=run", "--export-memory"]);
        if shared {
            linker.args(["--import-memory", "--shared-memory", "--max-memory=524288"]);
        }
        tool(
            linker
                .arg(&guest_object)
                .arg(&provider_object)
                .arg("-o")
                .arg(&module),
        );
        let imports = WasmHostImports {
            memory,
            wasmtime_preload: shared.then_some(&shared_environment),
        };
        for host in [ExecutionHost::Node, ExecutionHost::Wasmtime] {
            let result = host
                .run_i64_export(&module, "run", &[], &imports, root.path())
                .unwrap();
            assert_eq!(result.stdout, b"42\n", "{host:?}, {name}");
        }
    }
}

#[test]
fn chromium_memory64_host_observes_output_and_canvas_interaction() {
    let root = jai_test_support::TestRoot::new("memory64-browser");
    let host_ir = root.join("host.ll");
    let host_object = root.join("host.o");
    let browser_ir = root.join("browser.ll");
    let browser_object = root.join("browser.o");
    let module = root.join("browser.wasm");
    std::fs::write(&host_ir, include_str!("wasm_host/host.ll")).unwrap();
    std::fs::write(&browser_ir, include_str!("wasm_host/browser.ll")).unwrap();
    for (ir, object) in [(&host_ir, &host_object), (&browser_ir, &browser_object)] {
        tool(
            Command::new("llc")
                .args(["-mtriple=wasm64-unknown-unknown", "-filetype=obj"])
                .arg(ir)
                .arg("-o")
                .arg(object),
        );
    }
    tool(
        Command::new("wasm-ld")
            .args([
                "-mwasm64",
                "--no-entry",
                "--export=run",
                "--export=interact",
                "--export-memory",
            ])
            .arg(&host_object)
            .arg(&browser_object)
            .arg("-o")
            .arg(&module),
    );
    let output =
        jai_driver_test_support::native::wasm_browser::run_wasm_in_chromium(&module, root.path())
            .unwrap();
    let dom = String::from_utf8(output.stdout).unwrap();
    for expected in [
        "data-status=\"passed\"",
        "data-initial=\"43\"",
        "data-interaction=\"12\"",
        "data-debug-breaks=\"1\"",
        "data-pixel=\"17,34,51,255\"",
        "<pre id=\"stdout\">wasm64 host\n</pre>",
        "<pre id=\"stderr\">error stream\n</pre>",
    ] {
        assert!(dom.contains(expected), "missing {expected:?}:\n{dom}");
    }

    let trapping_ir = root.join("browser-trapping.ll");
    let trapping_object = root.join("browser-trapping.o");
    let trapping_module = root.join("browser-trapping.wasm");
    let browser_source = include_str!("wasm_host/browser.ll");
    let return_value = "  %result = add i64 %value, 7\n  ret i64 %result";
    assert!(browser_source.contains(return_value));
    std::fs::write(
        &trapping_ir,
        browser_source.replace(return_value, "  unreachable"),
    )
    .unwrap();
    tool(
        Command::new("llc")
            .args(["-mtriple=wasm64-unknown-unknown", "-filetype=obj"])
            .arg(&trapping_ir)
            .arg("-o")
            .arg(&trapping_object),
    );
    tool(
        Command::new("wasm-ld")
            .args([
                "-mwasm64",
                "--no-entry",
                "--export=run",
                "--export=interact",
                "--export-memory",
            ])
            .arg(&host_object)
            .arg(&trapping_object)
            .arg("-o")
            .arg(&trapping_module),
    );
    let trapping = jai_driver_test_support::native::wasm_browser::run_wasm_in_chromium(
        &trapping_module,
        root.path(),
    )
    .unwrap();
    let dom = String::from_utf8(trapping.stdout).unwrap();
    assert!(dom.contains("data-status=\"failed\""), "{dom}");
    assert!(dom.contains("unreachable"), "{dom}");

    // A wasm32 fixture is a negative host control, not a Jai target.
    let wrong_module = root.join("wrong-width.wasm");
    for (ir, object) in [(&host_ir, &host_object), (&browser_ir, &browser_object)] {
        tool(
            Command::new("llc")
                .args(["-mtriple=wasm32-unknown-unknown", "-filetype=obj"])
                .arg(ir)
                .arg("-o")
                .arg(object),
        );
    }
    tool(
        Command::new("wasm-ld")
            .args([
                "-mwasm32",
                "--no-entry",
                "--export=run",
                "--export=interact",
                "--export-memory",
            ])
            .arg(&host_object)
            .arg(&browser_object)
            .arg("-o")
            .arg(&wrong_module),
    );
    let wrong_width = jai_driver_test_support::native::wasm_browser::run_wasm_in_chromium(
        &wrong_module,
        root.path(),
    )
    .unwrap();
    let dom = String::from_utf8(wrong_width.stdout).unwrap();
    assert!(dom.contains("data-status=\"failed\""), "{dom}");
    assert!(dom.contains("must use wasm64 linear memory"), "{dom}");
}

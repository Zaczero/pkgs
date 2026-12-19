//! Exercise installed-style Linux desktop bindings against native providers and SDK headers.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

use jai_test_support::TestRoot;

use super::checked_stdout as run;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn both(dir: &Path, source: &Path) {
    let (bin, modules) = super::desktop_link::toolchain();
    for (mode, target) in [("check", "linux-arm64"), ("run", "linux-x64")] {
        let mut c = Command::new(&bin);
        c.current_dir(dir)
            .env("JAI_MODULES_DIR", &modules)
            .arg(mode)
            .arg(source)
            .args(["-target", target, "-quiet", "-j", "1"]);
        if mode == "run" {
            c.arg("-o").arg(dir.join("probe"));
        }
        run(&mut c);
    }
}

#[test]
fn bare_linux_imports() {
    let scratch = TestRoot::new("imports");
    let main = scratch.join("main.jai");
    fs::write(
        &main,
        "S :: #import \"SDL\"; I :: #import \"ImGui\"; V :: #import \"Vulkan\"; main :: () {}\n",
    )
    .unwrap();
    both(&scratch, &main);
}

#[test]
fn sdl_x11_enum_aliases_follow_their_types() {
    let scratch = TestRoot::new("sdl-aliases");
    let main = scratch.join("main.jai");
    fs::write(
        &main,
        r#"#import "SDL";
#assert SDL_SYSWM_UNKNOWN == SDL_SYSWM_TYPE.SDL_SYSWM_UNKNOWN;
#if OS == .LINUX {
    #assert XOMOrientation_LTR_TTB == XOrientation.XOMOrientation_LTR_TTB;
    #assert XIMBitmapType == XIMStatusDataType.XIMBitmapType;
} else {
    #assert !#exists(XOMOrientation_LTR_TTB);
    #assert !#exists(XIMBitmapType);
}
main :: () {}
"#,
    )
    .unwrap();
    let (bin, modules) = super::desktop_link::toolchain();
    for target in ["linux-x64", "windows-x64", "macos-arm64"] {
        run(Command::new(&bin)
            .current_dir(&scratch)
            .env("JAI_MODULES_DIR", &modules)
            .arg("check")
            .arg(&main)
            .args(["-target", target, "-no_dce", "-j", "1", "-quiet"]));
    }
}

#[test]
fn sdl2_events() {
    both(
        &TestRoot::new("events"),
        &root().join("modules/SDL/tests/events.jai"),
    );
}
#[test]
fn imgui_headless_draw_lists() {
    both(
        &TestRoot::new("frame"),
        &root().join("modules/ImGui/tests/headless.jai"),
    );
}
#[test]
fn vulkan_loader_and_surface_defaults() {
    both(
        &TestRoot::new("loader"),
        &root().join("modules/Vulkan/tests/linux_loader.jai"),
    );
}

#[test]
fn public_record_layouts_match_sdk() {
    let scratch = TestRoot::new("abi");
    let root = root();
    for (module, oracle, packages) in [
        ("SDL", "tests/layout_oracle.c", &["sdl2"][..]),
        ("ImGui", "abi_oracle.cpp", &[][..]),
        ("Vulkan", "tests/linux_wsi_oracle.c", &["vulkan"][..]),
    ] {
        let suite = root.join("modules").join(module);
        let mut cc = if module == "ImGui" {
            Command::new(env::var_os("CXX").unwrap_or_else(|| "c++".into()))
        } else {
            Command::new(env::var_os("CC").unwrap_or_else(|| "cc".into()))
        };
        if !packages.is_empty() {
            cc.args(
                run(Command::new("pkg-config").arg("--cflags").args(packages)).split_whitespace(),
            );
        }
        let exe = scratch.join("oracle");
        run(cc
            .arg("-I")
            .arg(root.join("vendor/imgui"))
            .arg(suite.join(oracle))
            .arg("-o")
            .arg(&exe));
        let mut text = format!("M :: #import \"{module}\";\n");
        let mut probe = String::new();
        for line in run(&mut Command::new(exe)).lines() {
            let columns: Vec<_> = line.split('|').collect();
            match columns.as_slice() {
                ["type", name, size, align] => {
                    let ty = name
                        .strip_suffix(" *")
                        .map_or_else(|| format!("M.{name}"), |n| format!("*M.{n}"));
                    writeln!(text, "#assert size_of({ty}) == {size} && align_of({ty}) == {align}, \"{name} size/alignment\";").unwrap();
                },
                ["field", ty, field, offset] => {
                    writeln!(probe, "{{ x: M.{ty}; if cast(*u8) *x.{field} - cast(*u8) *x != {offset} return false; }}").unwrap();
                },
                // The native oracles also serve separate enum and nested-path contracts.
                ["value" | "path", ..] => (),
                _ => panic!("invalid {module} oracle row: {line}"),
            }
        }
        assert!(!probe.is_empty());
        writeln!(text, "layout :: () -> bool {{\n{probe}return true;\n}}\n#assert #run layout();\nmain :: () -> s32 {{ if !layout() return 1; return 0; }}").unwrap();
        let fixture = scratch.join(format!("{module}.jai"));
        fs::write(&fixture, text).unwrap();
        both(&scratch, &fixture);
    }
}

//! Exercise desktop block publication with real implicit-addend relocations, without an SDK.
use std::fs;
use std::path::Path;
use std::process::Command;

use jai_runtime_abi::snapshot::{COFF_BLOCK_SECTION, MACHO_BLOCK_SECTION, Requirement};
use jai_semantic_model::{Target, TargetSpec};
use jai_test_support::{TestRoot, require_cross_clang, require_llvm_tool};

use crate::{OutputKind, validate_snapshot_artifact, validate_snapshot_object};

const WINDOWS: &str = "x86_64-pc-windows-msvc";
const MAC: &str = "x86_64-apple-macos11";
const EXPECTED: &[Requirement] = &[Requirement {
    fingerprint: [0x37; 32],
    fragment_count: 1,
    logical_bytes: 32,
    physical_bytes: 32,
}];

fn run(command: &mut Command) {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{command:?}: {output:?}");
}

fn compile(root: &Path, triple: &str, ir: &str) -> Vec<u8> {
    fs::write(root.join("blocks.ll"), ir).unwrap();
    run(Command::new(require_cross_clang()).current_dir(root).args([
        "-target",
        triple,
        "-c",
        "blocks.ll",
        "-o",
        "blocks.o",
    ]));
    fs::read(root.join("blocks.o")).unwrap()
}

// Both rows reference the same symbol. Only the in-place addend distinguishes
// disjoint [0,16), [16,32) from the overlapping case starting at byte 8.
fn blocks(section: &str, storage: &str, second: u32) -> String {
    format!(
        r#"
%row = type {{ ptr, i64 }}
@payload = global [4 x i64] [i64 1, i64 2, i64 3, i64 4], align 16
@rows = private global [2 x %row] [
  %row {{ ptr @payload, i64 16 }},
  %row {{ ptr getelementptr (i8, ptr @payload, i64 {second}), i64 16 }}], align 8
@directory = private constant {{ i64, ptr }} {{ i64 2, ptr @rows }}, align 8
@slot = private {storage} ptr @directory, section "{section}", align 8
@llvm.used = appending global [1 x ptr] [ptr @slot], section "llvm.metadata"
"#
    )
}

#[test]
fn desktop_objects_and_archives_publish_one_directory() {
    for (target, triple, section) in [
        (Target::WindowsX64, WINDOWS, COFF_BLOCK_SECTION),
        (
            Target::WindowsArm64,
            "aarch64-pc-windows-msvc",
            COFF_BLOCK_SECTION,
        ),
        (Target::MacosX64, MAC, MACHO_BLOCK_SECTION),
        (
            Target::MacosArm64,
            "arm64-apple-macos11",
            MACHO_BLOCK_SECTION,
        ),
    ] {
        let root = TestRoot::new("desktop-blocks");
        let object = compile(&root, triple, &blocks(section, "constant", 16));
        assert_eq!(
            validate_snapshot_object(&object, EXPECTED),
            Ok(()),
            "{triple}"
        );
        assert!(
            validate_snapshot_object(&object, &[]).is_err(),
            "surplus slot: {triple}"
        );
        run(Command::new(require_llvm_tool("llvm-ar"))
            .current_dir(root.path())
            .args(["rcs", "blocks.a", "blocks.o"]));
        let archive = fs::read(root.join("blocks.a")).unwrap();
        let validate = |expected: &[Requirement]| {
            validate_snapshot_artifact(
                &archive,
                OutputKind::StaticArchive,
                &TargetSpec::of(target),
                expected,
            )
        };
        assert_eq!(validate(EXPECTED), Ok(()), "{triple}");
        assert!(validate(&[]).is_err(), "surplus archive slot: {triple}");
        let overlap = compile(&root, triple, &blocks(section, "constant", 8));
        assert!(
            validate_snapshot_object(&overlap, EXPECTED).is_err(),
            "overlapping blocks: {triple}"
        );
    }
}

#[test]
fn mach_o_blocks_must_be_in_the_runtime_segment() {
    let root = TestRoot::new("misplaced-blocks");
    let ir = blocks(
        "__DATA_CONST,__jai_blocks1,regular,no_dead_strip",
        "constant",
        16,
    );
    let object = compile(&root, MAC, &ir);
    assert!(validate_snapshot_object(&object, EXPECTED).is_err());
}

#[test]
fn pe_slots_must_link_between_read_only_runtime_sentinels() {
    let root = TestRoot::new("pe-blocks");
    let runtime = r#"
@first = constant ptr null, section ".jaib1$A", align 8
@last = constant ptr null, section ".jaib1$Z", align 8
define i32 @main() { ret i32 0 }
"#;
    // Keep the runtime anchors separate, just like startup at final link.
    compile(&root, WINDOWS, runtime);
    fs::rename(root.join("blocks.o"), root.join("runtime.o")).unwrap();
    let missing = compile(&root, WINDOWS, "@no_slots = global i32 1");
    assert!(validate_snapshot_object(&missing, EXPECTED).is_err());
    let link = || {
        run(Command::new(require_llvm_tool("lld-link"))
            .current_dir(root.path())
            .args([
                "/nodefaultlib",
                "/entry:main",
                "/subsystem:console",
                "/opt:ref",
                "/out:blocks.exe",
                "blocks.o",
                "runtime.o",
            ]));
        let image = fs::read(root.join("blocks.exe")).unwrap();
        validate_snapshot_artifact(
            &image,
            OutputKind::Executable,
            &TargetSpec::of(Target::WindowsX64),
            EXPECTED,
        )
    };
    assert!(link().is_err());
    let valid = compile(&root, WINDOWS, &blocks(COFF_BLOCK_SECTION, "constant", 16));
    assert_eq!(validate_snapshot_object(&valid, EXPECTED), Ok(()));
    assert_eq!(link(), Ok(()));
    // A writable contribution can end up in a second .jaib1 section. The image
    // still has one nonzero slot, but the runtime cannot reach it.
    let writable = compile(&root, WINDOWS, &blocks(COFF_BLOCK_SECTION, "global", 16));
    assert!(validate_snapshot_object(&writable, EXPECTED).is_err());
    assert!(link().is_err());
}

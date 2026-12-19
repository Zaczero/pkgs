//! A target workspace registers native storage while its metaprogram drives the build.
use std::path::PathBuf;
use std::process::Command;

use object::{Object, ObjectSection};

const BUILD_CHILD: &str = r#"#import "Compiler";
#run { child := compiler_create_workspace(); add_build_file("child.jai", child); }
"#;

fn build_guest(
    scratch: &jai_test_support::TestRoot,
    source: &[u8],
    build: &str,
) -> std::process::Output {
    std::fs::write(scratch.join("child.jai"), source).unwrap();
    std::fs::write(scratch.join("build.jai"), build).unwrap();
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .args([
            "build",
            "child.jai",
            "-o",
            "child",
            "-j",
            "1",
            "-no_color",
            "---",
            "meta",
            "build.jai",
        ])
        .env(
            "JAI_MODULES_DIR",
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
        )
        .current_dir(scratch.path())
        .output()
        .unwrap()
}

#[test]
fn guest_data_keeps_identity_reset_policy_and_named_section_in_the_child() {
    let scratch = jai_test_support::TestRoot::new("guest-data");
    let result = build_guest(
        &scratch,
        include_bytes!("../fixtures/guest_data.jai"),
        BUILD_CHILD,
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let child = scratch.join("child");
    assert_eq!(Command::new(&child).status().unwrap().code(), Some(42));
    let elf = std::fs::read(child).unwrap();
    let object = object::File::parse(&*elf).unwrap();
    let section = object.section_by_name(".jai_test").unwrap();
    assert_eq!(section.data().unwrap(), [11]);
    assert!(
        matches!(section.flags(), object::SectionFlags::Elf { sh_flags } if sh_flags & u64::from(object::elf::SHF_WRITE | object::elf::SHF_EXECINSTR) == 0)
    );
}

#[test]
fn guest_data_relocations_select_file_storage_and_callback_for_the_child() {
    let scratch = jai_test_support::TestRoot::new("guest-data-relocations");
    let result = build_guest(
        &scratch,
        include_bytes!("../fixtures/guest_data_relocations.jai"),
        BUILD_CHILD,
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        Command::new(scratch.join("child")).status().unwrap().code(),
        Some(31)
    );
}

#[test]
fn guest_data_refuses_callback_from_a_superseded_body_revision() {
    let scratch = jai_test_support::TestRoot::new("guest-data-stale-callback");
    let result = build_guest(
        &scratch,
        include_bytes!("../fixtures/guest_data_stale_callback.jai"),
        include_str!("../fixtures/guest_data_stale_build.jai"),
    );
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert_eq!(result.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("Compiler data callable is not its original published body revision"),
        "{stderr}"
    );
    assert!(!scratch.join("child").try_exists().unwrap());
}

#[test]
fn run_procedure_result_does_not_follow_a_later_body_edit() {
    let scratch = jai_test_support::TestRoot::new("run-procedure-stale");
    let result = build_guest(
        &scratch,
        br#"
Callback :: #type () -> s32 #no_context;
#no_context selected :: () -> s32 { return 61; } @selected
#no_context donor :: () -> s32 { return 82; } @selected
make :: () -> Callback { return selected; }
callback :: #run make();
#program_export "main" main :: () -> s32 #c_call { return callback(); }
"#,
        include_str!("../fixtures/guest_data_stale_build.jai"),
    );
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert_eq!(result.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("#run procedure refers to a superseded body revision"),
        "{stderr}"
    );
    assert!(!scratch.join("child").try_exists().unwrap());
}

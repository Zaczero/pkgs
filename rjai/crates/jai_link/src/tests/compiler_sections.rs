//! Stock LLD output, not assembler intent, is the publication oracle.
use jai_semantic_model::NativeSection::FileBacked;
use jai_semantic_model::{FrozenTarget, NativeDataFlags as F, Target};
use object::{Object, ObjectSection};

use super::*;

// A reader must see these bytes even when stock LLD would normally merge the
// named input into .text or .data. The wildcard-looking sibling must stay out.
const SOURCE: &str = r#"
module asm ".section .text.reader,\22axR\22,%progbits\0A.byte 73\0A.previous"
module asm ".section .read.empty,\22aR\22,%progbits\0A.previous"
@relro_sibling = global i8 37, section ".data.rel.ro.custom"
@placed = global i8 59, section ".data.glob*\5Cbox[1]"
@other = global i8 51, section ".data.globABbox1"
@quoted = global i8 31, section ".ordinary.\22p\5Cq"
@llvm.used = appending global [4 x ptr] [ptr @placed, ptr @other, ptr @quoted, ptr @relro_sibling], section "llvm.metadata"
define void @_start() { ret void }
"#;

fn compile_linux_ir(
    tmp: &jai_test_support::TestRoot,
    clang: &std::path::Path,
    target: &FrozenTarget,
    source: &str,
) -> std::path::PathBuf {
    let ir = tmp.join("input.ll");
    let triple = target.codegen_triple();
    std::fs::write(
        &ir,
        format!(
            r#"target triple = "{triple}"
{source}"#
        ),
    )
    .unwrap();
    let obj = tmp.join("input.o");
    let compile = Command::new(clang)
        .arg(format!("--target={triple}"))
        .args(["-x", "ir", "-c"])
        .arg(&ir)
        .arg("-o")
        .arg(&obj)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "{}",
        String::from_utf8_lossy(&compile.stderr)
    );
    obj
}

#[test]
fn compiler_sections_survive_default_link_and_custom_images_are_checked() {
    let tmp = jai_test_support::TestRoot::new("named-sections");
    let ld = jai_test_support::require_llvm_tool("ld.lld");
    let clang = jai_test_support::require_cross_clang();
    let linker = required_linker();
    let required = CompilerSections::from_inputs(
        &[
            (".text.reader".into(), FileBacked(F::Executable)),
            (".data.glob*\\box[1]".into(), FileBacked(F::Writable)),
            (".ordinary.\"p\\q".into(), FileBacked(F::Writable)),
            (".read.empty".into(), FileBacked(F::ReadOnly)),
            (".data.rel.ro.custom".into(), FileBacked(F::Writable)),
        ]
        .into(),
        &Default::default(),
    )
    .unwrap();
    for arch in [Target::LinuxX64, Target::LinuxArm64] {
        let target = FrozenTarget::of(arch);
        let obj = compile_linux_ir(&tmp, &clang, &target, SOURCE);
        for kind in [
            OutputKind::StaticArchive,
            OutputKind::Executable,
            OutputKind::PositionIndependentExecutable,
            OutputKind::SharedLibrary,
        ] {
            let out = tmp.join(format!("{arch:?}.{kind:?}"));
            let mut plan = LinkPlan::new(kind, &out, target.clone());
            if matches!(
                kind,
                OutputKind::Executable | OutputKind::PositionIndependentExecutable
            ) {
                plan.startup = Some(StartupPlan::new("_start"));
            }
            plan.objects.push(obj.clone());
            plan.compiler_sections = required.clone();
            linker.link(&plan).unwrap();
            let bytes = std::fs::read(&out).unwrap();
            if kind != OutputKind::StaticArchive {
                let file = object::File::parse(bytes.as_slice()).unwrap();
                for (name, expected) in [
                    (".text.reader", &[73][..]),
                    (".data.glob*\\box[1]", &[59]),
                    (".ordinary.\"p\\q", &[31]),
                    (".read.empty", &[]),
                    (".data.rel.ro.custom", &[37]),
                ] {
                    assert_eq!(
                        file.section_by_name(name).unwrap().data().unwrap(),
                        expected,
                        "{name:?}"
                    );
                }
                assert!(
                    required
                        .validate(&std::fs::read(&obj).unwrap(), kind, target.semantic())
                        .is_err()
                );
            }
        }
        let override_script = tmp.join("explicit.ld");
        std::fs::write(&override_script, "OVERWRITE_SECTIONS {}\n").unwrap();
        let mut override_plan = LinkPlan::new(
            OutputKind::SharedLibrary,
            tmp.join("explicit.so"),
            target.clone(),
        );
        override_plan.compiler_sections = required.clone();
        override_plan.objects.push(obj.clone());
        override_plan.raw_args = vec!["-T".into(), override_script.into_os_string()];
        assert!(
            linker
                .link(&override_plan)
                .unwrap_err()
                .message()
                .contains("missing required section")
        );
        let output = tmp.join("external.so");
        let mut command = Command::new(&ld);
        command.arg("-shared").arg(&obj).arg("-o").arg(&output);
        assert!(command.status().unwrap().success());
        assert!(
            required
                .validate(
                    &std::fs::read(&output).unwrap(),
                    OutputKind::SharedLibrary,
                    target.semantic()
                )
                .unwrap_err()
                .message()
                .contains("missing required section")
        );
        // Satisfy the names/section flags but deny execution in the LOAD.
        let script = tmp.join("external.ld");
        let script_text = required
            .default_script()
            .unwrap()
            .unwrap()
            .replace("OVERWRITE_SECTIONS", "SECTIONS")
            .replace(") }", ") } :all");
        std::fs::write(
            &script,
            format!("PHDRS {{ all PT_LOAD FLAGS(6); }}\n{script_text}"),
        )
        .unwrap();
        assert!(command.arg("-T").arg(&script).status().unwrap().success());
        assert!(
            required
                .validate(
                    &std::fs::read(&output).unwrap(),
                    OutputKind::SharedLibrary,
                    target.semantic()
                )
                .unwrap_err()
                .message()
                .contains("LOAD permissions")
        );
    }
}

#[test]
fn external_file_backed_sections_require_entry_access_and_no_loader_role() {
    let tmp = jai_test_support::TestRoot::new("section-loader-roles");
    let clang = jai_test_support::require_cross_clang();
    let ld = jai_test_support::require_llvm_tool("ld.lld");
    for arch in [Target::LinuxX64, Target::LinuxArm64] {
        let target = FrozenTarget::of(arch);
        let obj = compile_linux_ir(
            &tmp,
            &clang,
            &target,
            include_str!("compiler_sections/loader_roles.ll"),
        );
        let check = |bytes: &[u8], kind, name: &str, access| {
            CompilerSections::from_inputs(
                &[(name.into(), FileBacked(access))].into(),
                &Default::default(),
            )
            .unwrap()
            .validate(bytes, kind, target.semantic())
        };
        let bytes = std::fs::read(&obj).unwrap();
        check(&bytes, OutputKind::Relocatable, ".init_array", F::Writable).unwrap();
        for (text, callbacks) in [
            (include_str!("compiler_sections/callbacks.ld"), true),
            (include_str!("compiler_sections/partial_relro.ld"), false),
        ] {
            let script = tmp.join("external.ld");
            std::fs::write(&script, text).unwrap();
            let out = tmp.join("external.so");
            assert!(
                Command::new(&ld)
                    .args(["-shared", "--gc-sections", "-T"])
                    .arg(&script)
                    .arg(&obj)
                    .arg("-o")
                    .arg(&out)
                    .status()
                    .unwrap()
                    .success()
            );
            let bytes = std::fs::read(&out).unwrap();
            let validate = |name, access| check(&bytes, OutputKind::SharedLibrary, name, access);
            if callbacks {
                // Custom placement can keep even canonical .data.rel.ro writable.
                validate(".data.rel.ro", F::Writable).unwrap();
                assert!(
                    validate(".init_array", F::Writable)
                        .unwrap_err()
                        .message()
                        .contains("loader callbacks")
                );
            } else {
                // One byte in the range and another just beyond its partial end.
                for name in [".data.rel.ro", ".data.rel.ro.custom"] {
                    assert!(
                        validate(name, F::Writable)
                            .unwrap_err()
                            .message()
                            .contains("GNU_RELRO page")
                    );
                }
                assert!(
                    validate(".read_only", F::ReadOnly)
                        .unwrap_err()
                        .message()
                        .contains("LOAD permissions")
                );
            }
        }
    }
}

#[test]
fn native_sections_survive_link_but_not_permission_changes() {
    use jai_semantic_model::{NativeCompilerGlobal, NativeDataPlacement, NativeSection};
    let tmp = jai_test_support::TestRoot::new("native-sections");
    let clang = jai_test_support::require_cross_clang();
    let zero = NativeSection::ZeroFill(F::Writable);
    let required = CompilerSections::from_inputs(
        &[
            (".ro".into(), FileBacked(F::ReadOnly)),
            (".rw".into(), FileBacked(F::Writable)),
            (".rx".into(), FileBacked(F::Executable)),
            (".zero".into(), zero),
        ]
        .into(),
        &[("zz".into(), NativeCompilerGlobal {
            source: None,
            logical_size: 33,
            alignment: 16,
            bytes: vec![],
            relocations: vec![],
            placement: NativeDataPlacement::Segment {
                name: ".zero".into(),
                section: zero,
            },
        })]
        .into(),
    )
    .unwrap();
    let check = |command: &mut Command| {
        let output = command.current_dir(tmp.path()).output().unwrap();
        assert!(
            output.status.success(),
            "{command:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    for (arch, ld, source, args, change) in [
        (
            Target::WindowsX64,
            jai_test_support::require_llvm_tool("lld-link"),
            r#"
@a = hidden constant ptr @b, section ".ro"
@b = hidden global i8 2, section ".rw"
module asm ".pushsection \22.rx\22,\22xr\22\0A.byte 3\0A.popsection\0A.pushsection \22.zero\22,\22bw\22\0A.balign 16\0A.globl zz\0Azz:\0A.zero 33\0A.popsection"
define i32 @main(){ ret i32 0 }
"#,
            &[
                "/nodefaultlib",
                "/subsystem:console",
                "/entry:main",
                "/out:image.exe",
            ][..],
            &["/section:.ro,RW"][..],
        ),
        (
            Target::MacosX64,
            jai_test_support::resolve_external_tool("ld64.lld").unwrap(),
            r#"
@a = hidden constant ptr @b, section "__DATA_CONST,.ro,regular,no_dead_strip"
@b = hidden global i8 2, section "__DATA,.rw,regular,no_dead_strip"
@c = hidden global i8 3, section "__TEXT,.rx,regular,no_dead_strip"
module asm ".private_extern _zz\0A.zerofill __DATA,\22.zero\22,_zz,33,4\0A.no_dead_strip _zz"
define i32 @main(){ ret i32 0 }
"#,
            &[
                "-arch",
                "x86_64",
                "-platform_version",
                "macos",
                "11",
                "11",
                "-dead_strip",
                "-o",
                "image.exe",
            ][..],
            &["-rename_section", "__DATA_CONST", ".ro", "__DATA", ".ro"][..],
        ),
    ] {
        let target = FrozenTarget::of(arch);
        std::fs::write(tmp.join("in.ll"), source).unwrap();
        check(
            Command::new(&clang)
                .arg(format!("--target={}", target.codegen_triple()))
                .args(["-c", "in.ll", "-o", "in.o"]),
        );
        let validate = |name: &str, kind| {
            required.validate(
                &std::fs::read(tmp.join(name)).unwrap(),
                kind,
                target.semantic(),
            )
        };
        validate("in.o", OutputKind::Relocatable).unwrap();
        let mut command = Command::new(&ld);
        check(command.args(args).arg("in.o"));
        validate("image.exe", OutputKind::Executable).unwrap();
        check(command.args(change));
        assert!(
            validate("image.exe", OutputKind::Executable)
                .unwrap_err()
                .message()
                .contains(".ro")
        );
    }
}

#[test]
fn dwarf_index_policy_preserves_other_inputs_with_the_same_basename() {
    let tmp = jai_test_support::TestRoot::new("debug-index");
    let ld = jai_test_support::require_llvm_tool("ld.lld");
    let clang = jai_test_support::require_cross_clang();
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut objects = Vec::new();
    for (directory, marker) in [("jai dir", 11), ("other", 37)] {
        let source = tmp.join(format!("{directory}.c"));
        let object = tmp.join(directory).join("module.o");
        std::fs::create_dir(object.parent().unwrap()).unwrap();
        std::fs::write(
            &source,
            format!("int probe{marker}(void) {{ return {marker}; }}"),
        )
        .unwrap();
        assert!(
            Command::new(&clang)
                .arg(format!("--target={}", target.codegen_triple()))
                .args(["-g", "-gdwarf-5", "-gpubnames", "-c"])
                .arg(source)
                .arg("-o")
                .arg(&object)
                .status()
                .unwrap()
                .success()
        );
        objects.push(object);
    }
    let mut owned = std::fs::read(&objects[0]).unwrap();
    exclude_elf_debug_index(&mut owned).unwrap();
    std::fs::write(&objects[0], owned).unwrap();
    let names = |path: &std::path::Path| {
        let output = Command::new(jai_test_support::require_llvm_tool("llvm-dwarfdump"))
            .arg("--debug-names")
            .arg(path)
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    let out = tmp.join("both.so");
    assert!(
        Command::new(&ld)
            .arg("-shared")
            .args(&objects)
            .arg("-o")
            .arg(&out)
            .status()
            .unwrap()
            .success()
    );
    assert!(names(&objects[0]).contains("probe11"));
    let index = names(&out);
    assert!(
        index.contains("probe37") && !index.contains("probe11"),
        "{index}"
    );
}

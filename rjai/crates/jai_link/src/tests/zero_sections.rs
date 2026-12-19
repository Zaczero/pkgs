//! Check the actual source of target zeroes: neither a NOBITS header in a
//! file-backed LOAD nor a mapped range initialized by ELF copy relocation is enough.
use jai_semantic_model::{
    FrozenTarget, NativeCompilerGlobal, NativeDataFlags, NativeDataPlacement, NativeSection, Target,
};

use super::*;

fn required(name: &str, size: u64) -> CompilerSections {
    let section = NativeSection::ZeroFill(NativeDataFlags::Writable);
    CompilerSections::from_inputs(
        &[(name.into(), section)].into(),
        &[("data".into(), NativeCompilerGlobal {
            source: None,
            logical_size: size,
            alignment: 1,
            bytes: vec![],
            relocations: vec![],
            placement: NativeDataPlacement::Segment {
                name: name.into(),
                section,
            },
        })]
        .into(),
    )
    .unwrap()
}

#[test]
fn zero_fill_publication_requires_loader_zeroes_not_file_padding_or_dynamic_writes() {
    let tmp = jai_test_support::TestRoot::new("zero-sections");
    let cc = jai_test_support::require_cross_clang();
    let ld = jai_test_support::require_llvm_tool("ld.lld");
    let linker = required_linker();
    let zero = tmp.join("zero.ll");
    std::fs::write(&zero, "@data = hidden global [33 x i8] zeroinitializer, align 16 \"bss-section\"=\".rjai.zero\"\n@llvm.used = appending global [1 x ptr] [ptr @data], section \"llvm.metadata\"\ndefine void @_start() { ret void }\n").unwrap();
    let exporter = tmp.join("export.c");
    let importer = tmp.join("import.c");
    std::fs::write(&exporter, "unsigned char foreign_data[17] = {73};\n").unwrap();
    std::fs::write(
        &importer,
        "extern unsigned char foreign_data[]; int _start(void) { return foreign_data[0]; }\n",
    )
    .unwrap();
    let script = tmp.join("external.ld");
    std::fs::write(&script, "PHDRS { header PT_LOAD FLAGS(5); data PT_LOAD FLAGS(6); } SECTIONS { . = 0x10000; .text : { *(.text*) } :header . = ALIGN(65536); .rjai.zero : { *(.rjai.zero) } :data .trailing : { BYTE(19) } :data }").unwrap();
    let check = |command: &mut Command| {
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{command:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    for arch in [Target::LinuxX64, Target::LinuxArm64] {
        let target = FrozenTarget::of(arch);
        let compile = |source: &Path, object: &Path, pic: bool| {
            check(
                Command::new(&cc)
                    .arg(format!("--target={}", target.codegen_triple()))
                    .arg(if pic { "-fPIC" } else { "-fno-pic" })
                    .args(["-ffreestanding", "-c"])
                    .arg(source)
                    .arg("-o")
                    .arg(object),
            );
        };
        let object = tmp.join(format!("{arch:?}.o"));
        compile(&zero, &object, false);
        let sections = required(".rjai.zero", 33);
        sections
            .validate(
                &std::fs::read(&object).unwrap(),
                OutputKind::Relocatable,
                target.semantic(),
            )
            .unwrap();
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
            plan.objects.push(object.clone());
            plan.compiler_sections = sections.clone();
            linker.link(&plan).unwrap();
        }
        let out = tmp.join("external.exe");
        check(
            Command::new(&ld)
                .args(["-e", "_start", "-static", "-T"])
                .arg(&script)
                .arg(&object)
                .arg("-o")
                .arg(&out),
        );
        let bytes = std::fs::read(&out).unwrap();
        let error = sections
            .validate(&bytes, OutputKind::Executable, target.semantic())
            .unwrap_err();
        assert!(
            error.message().contains("zero-fill memory tail"),
            "{error:?}"
        );
        let export_object = tmp.join("export.o");
        let import_object = tmp.join("import.o");
        let dso = tmp.join("supply.so");
        compile(&exporter, &export_object, true);
        compile(&importer, &import_object, false);
        check(
            Command::new(&ld)
                .arg("-shared")
                .arg(&export_object)
                .arg("-o")
                .arg(&dso),
        );
        check(
            Command::new(&ld)
                .args(["-e", "_start"])
                .arg(&import_object)
                .arg(&dso)
                .arg("-o")
                .arg(&out),
        );
        let bytes = std::fs::read(&out).unwrap();
        let error = required(".bss", 17)
            .validate(&bytes, OutputKind::Executable, target.semantic())
            .unwrap_err();
        assert!(
            error.message().contains("relocation writes zero-fill data"),
            "{error:?}"
        );
    }
}

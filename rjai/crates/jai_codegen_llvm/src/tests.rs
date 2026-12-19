use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Stdio};

use jai_base::{FileId, UnitFingerprint, UnitId, UnitInstanceFingerprint, UnitOwner};
use jai_jir::{FunctionBuilder, Terminator};
use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{
    AggregateKey, AggregateMemberLayout, ExecutableCallingConvention, ExecutableSignature,
    LayoutFieldRole, TargetSpec,
};
use object::{Object, ObjectSection, ObjectSymbol};

use super::*;

mod aapcs64_abi;
mod abi;
mod c_promotions;
mod calls;
mod cgu;
mod comparison;
mod constants;
mod context;
mod control_flow;
mod data_image;
mod debug_info;
mod differential;
mod floating_point;
mod inline_asm;
mod inlining;
mod ir_module;
mod jai_target_abi;
mod llvm_controls;
mod native;
mod places;
mod runtime_checks;
mod scalar_ops;
mod source;
use source::SourceProgram;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod startup;
mod sysv_aggregate_abi;
mod toolchain;
mod vm;
mod wasm_abi;
mod wasm_arithmetic;
mod win64_abi;

fn required_toolchain() -> LlvmToolchain {
    LlvmToolchain::default()
}

fn required_linker() -> jai_link::LldLinker {
    jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
        .with_development_archives(jai_link::DevelopmentArchives {
            runtime: env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB").into(),
            runtime_identity: jai_runtime::RUNTIME_IDENTITY,
            foreign_support: jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH.into(),
            i128_builtins: jai_runtime::I128_BUILTINS_ARCHIVE_PATH.into(),
        })
}

// The assembly fixtures use Linux x64 syscalls. Cross hosts still assemble,
// link and verify the resulting executable; Linux x64 also checks its exit code.
fn assert_linux_x64_executable(path: &std::path::Path) {
    let bytes = std::fs::read(path).unwrap();
    let elf = object::File::parse(bytes.as_slice()).unwrap();
    assert_eq!(elf.format(), object::BinaryFormat::Elf);
    assert_eq!(elf.architecture(), object::Architecture::X86_64);
    assert_eq!(elf.entry(), elf.symbol_by_name("_start").unwrap().address());
}

fn check_linux_x64_executable(path: &std::path::Path, expected: i32) {
    assert_linux_x64_executable(path);
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        assert_eq!(Command::new(path).status().unwrap().code(), Some(expected));
    }
}

fn jai_no_context_exit_startup(entry: &str) -> String {
    format!(
        ".text\n.globl _start\n_start:\n  sub $16, %rsp\n  movl $-991, (%rsp)\n  mov %rsp, %rdi\n  call {entry}\n  mov (%rsp), %edi\n  add $16, %rsp\n  mov $60, %eax\n  syscall\n"
    )
}

fn test_owner(file: FileId) -> UnitOwner {
    jai_test_support::standalone_owner_from_fingerprints(
        UnitId(file.0),
        file,
        UnitFingerprint::physical(&format!("llvm-test/{}", file.0), "test", "test", "user"),
        UnitInstanceFingerprint::standalone(
            &format!("llvm-test/{}", file.0),
            "test",
            "test",
            "user",
        ),
    )
}

fn debug_source_position(span: jai_jir::SourceSpan) -> jai_jir::DebugSourcePosition {
    let path = format!("llvm-test/{}", span.file.0);
    let mut bytes = vec![b' '; (span.range.end as usize).max(16)];
    bytes[12] = b'\n';
    let source = jai_base::SourceFile {
        id: span.file,
        path,
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(1),
        source: std::sync::Arc::from(bytes.as_slice()),
        lines: jai_base::LineIndex::new(&bytes),
        origin: None,
    };
    let context = jai_base::SourceAdmissionProjection::identity(std::sync::Arc::new(source), &[])
        .unwrap()
        .bind(test_owner(span.file))
        .unwrap();
    jai_jir::DebugSourcePosition::buffer(span, std::sync::Arc::new(context)).unwrap()
}

fn function_ir<'a>(ir: &'a str, name: &str) -> &'a str {
    let name = format!("@{name}(");
    let start = ir
        .match_indices("define ")
        .find(|(start, _)| ir[*start..].lines().next().unwrap().contains(&name))
        .unwrap()
        .0;
    &ir[start..start + ir[start..].find("\n}").unwrap() + 2]
}

/// LLVM prints function attributes in a numbered group shared by definitions and declarations.
fn ir_attributes<'a>(ir: &'a str, signature: &str) -> &'a str {
    let id = signature
        .split_whitespace()
        .find(|word| word.starts_with('#'))
        .expect("attribute group");
    ir.lines()
        .find(|line| line.starts_with(&format!("attributes {id} =")))
        .expect("attribute definition")
}

/// Inspect a single native initializer. Stand-ins represent the named relocation
/// endpoints; layout, constant construction and printing use the backend itself.
fn native_initializer(
    emitter: &LlvmModuleEmitter<'_>,
    id: jai_semantic_model::ConstId,
    ty: TypeId,
    storage: bool,
) -> Result<(String, String), CodegenError> {
    let context = Context::new(jai_llvm::Llvm::load()?)?;
    let module = context.module("initializer")?;
    let types = TypeCache::new(emitter, &context);
    let mut symbols = NamedValues::new();
    let mut declare =
        |name: &str| -> Result<(), CodegenError> {
            let name = emitter.symbol(name);
            let global = module.add_global(types.int(8)?, &name)?;
            symbols.insert(
                name,
                Rc::new(module.const_gep2(types.int(8)?, global.as_value(), &[
                    &module.const_int(types.int(64)?, 0, false)?,
                ])?),
            );
            Ok(())
        };
    if let Some(binding) = &emitter.data_image {
        for root in &binding.image.roots {
            declare(&root.symbol)?;
        }
    }
    if let Some(ConstantValue::ProcedureAddress { symbol, .. }) = emitter.constants.get(id) {
        declare(symbol)?;
    }
    let value = if storage {
        crate::data_image::storage_constant(&types, &module, &symbols, ty, id)?
    } else {
        crate::data_image::constant(&types, &module, &symbols, ty, id)?
    };
    module.add_global(value.ty(), "shape")?;
    module
        .add_global(value.ty(), "probe")?
        .set_initializer(&value)?;
    module.verify()?;
    let ir = module.print_ir()?;
    let shape = ir
        .lines()
        .find_map(|line| line.strip_prefix("@shape = external global "))
        .unwrap();
    let value = ir
        .lines()
        .find_map(|line| line.strip_prefix("@probe = global "))
        .unwrap()
        .strip_prefix(shape)
        .unwrap()
        .trim();
    Ok((shape.to_owned(), value.to_owned()))
}

fn inspect_signature(
    emitter: &LlvmModuleEmitter<'_>,
    signature: &ExecutableSignature,
    plan: &AbiPlan,
    attributes: bool,
) -> String {
    let context = Context::new(jai_llvm::Llvm::load().unwrap()).unwrap();
    let module = context.module("signature").unwrap();
    let types = TypeCache::new(emitter, &context);
    let physical =
        crate::abi::LoweredSignature::lower(&types, signature, plan, crate::abi::Site::Declaration)
            .unwrap();
    if attributes {
        physical.declare(&module, "probe").unwrap();
    } else {
        module.add_function("probe", &physical.ty).unwrap();
    }
    let ir = module.print_ir().unwrap();
    let line = ir
        .lines()
        .find(|line| line.starts_with("declare "))
        .unwrap();
    let (result, args) = line
        .strip_prefix("declare ")
        .unwrap()
        .split_once(" @probe(")
        .unwrap();
    if attributes {
        args.strip_suffix(')').unwrap().into()
    } else {
        format!("{result} ({args}")
    }
}
fn native_parameters(e: &LlvmModuleEmitter<'_>, s: &ExecutableSignature, p: &AbiPlan) -> String {
    inspect_signature(e, s, p, true)
}
fn native_signature(e: &LlvmModuleEmitter<'_>, s: &ExecutableSignature, p: &AbiPlan) -> String {
    inspect_signature(e, s, p, false)
}

fn inspect_type(
    e: &LlvmModuleEmitter<'_>,
    make: impl for<'ctx> FnOnce(&TypeCache<'_, '_, 'ctx>) -> Result<jai_llvm::Type<'ctx>, CodegenError>,
) -> String {
    let ctx = Context::new(jai_llvm::Llvm::load().unwrap()).unwrap();
    let types = TypeCache::new(e, &ctx);
    let module = ctx.module("type").unwrap();
    module.add_global(make(&types).unwrap(), "probe").unwrap();
    let ir = module.print_ir().unwrap();
    ir.lines()
        .find_map(|line| line.strip_prefix("@probe = external global "))
        .unwrap()
        .into()
}

/// IR inspection and object execution from the same native module, without a text round trip.
#[derive(Debug)]
struct NativeFixture {
    ir: String,
    object: Vec<u8>,
    snapshot_requirements: Vec<Requirement>,
}
impl Deref for NativeFixture {
    type Target = str;
    fn deref(&self) -> &str {
        &self.ir
    }
}
impl fmt::Display for NativeFixture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.ir)
    }
}
impl<'a> LlvmModuleEmitter<'a> {
    fn object_fixture(
        &self,
        functions: &[(&str, &Function)],
        options: &LlvmCodegenOptions,
    ) -> Result<NativeFixture, CodegenError> {
        self.native_fixture(ModuleFunctions::Standalone(functions), options)
    }
    fn certified_fixture(
        &mut self,
        program: &'a jai_jir::CertifiedJirProgram,
        options: &LlvmCodegenOptions,
    ) -> Result<NativeFixture, CodegenError> {
        let (prepared, rows) = self.prepare_program(program)?;
        prepared.native_fixture(
            ModuleFunctions::Certified {
                program,
                functions: &rows,
                debug: None,
            },
            options,
        )
    }
    fn native_fixture(
        &self,
        input: ModuleFunctions<'_>,
        options: &LlvmCodegenOptions,
    ) -> Result<NativeFixture, CodegenError> {
        let toolchain = required_toolchain();
        let llvm = toolchain.prepare_process(LlvmOutputFormat::Object)?;
        let context = llvm.context()?;
        let (module, requirements) =
            build_module(self, &context, input, None, None, LlvmOutputFormat::Object)?;
        module.set_target_triple(self.target.codegen_triple())?;
        let ir = module.print_ir()?;
        let emitted_requirements = requirements.clone();
        let (object, snapshot_requirements) = toolchain.compile_module(
            &llvm,
            module,
            requirements,
            self.target,
            options,
            LlvmOutputFormat::Object,
            &[],
        )?;
        assert_eq!(
            snapshot_requirements, emitted_requirements,
            "compiling a module must preserve its snapshot obligations"
        );
        Ok(NativeFixture {
            ir,
            object,
            snapshot_requirements,
        })
    }
}

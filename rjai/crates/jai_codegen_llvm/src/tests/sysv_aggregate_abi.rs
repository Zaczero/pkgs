//! SysV x86-64 C ABI for aggregate values: unions, structs and fixed arrays
//! crossing between functions this backend emits and C compiled by clang.
//!
//! Each test covers one classification or argument-assignment rule. It emits
//! its own module, links it with its own C checks program, and runs the result.
//! The C side calls into the emitted functions (and the emitted forwarders call
//! back into C), so both the incoming and the outgoing lowering of a class meet
//! clang's. The same signatures exercise the native C ABI on other hosts;
//! register-class and byval assertions inspect an explicit SysV artifact.

use jai_jir::{SignatureId, ValueClass};
use jai_semantic_model::Target;

use super::*;

mod argument_assignment;
mod memory_class;
mod register_classes;
mod resizable_array;

/// The type, aggregate and constant stores for one test's module, plus the
/// builders its functions share.
struct AbiFixture {
    types: TypeInterner,
    aggregates: AggregateStore,
    constants: ConstantInterner,
    next_signature: u32,
    next_fingerprint: u64,
}

impl AbiFixture {
    fn new() -> Self {
        Self {
            types: TypeInterner::new(),
            aggregates: AggregateStore::new(),
            constants: ConstantInterner::new(),
            next_signature: 1,
            next_fingerprint: 1,
        }
    }

    fn primitive(&mut self, primitive: PrimitiveType) -> TypeId {
        self.types.intern(Type::Primitive(primitive))
    }

    fn fixed_array(&mut self, element: TypeId, length: u64) -> TypeId {
        self.types.intern(Type::FixedArray { element, length })
    }

    fn distinct(&mut self, name: &str, underlying: TypeId) -> TypeId {
        self.types.intern(Type::Distinct {
            name: name.into(),
            nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
            underlying,
            variant_flags: 0,
        })
    }

    fn union(&mut self, name: &str, members: &[(&str, TypeId)]) -> TypeId {
        self.aggregate(AggregateKind::Union, name, false, members)
    }

    fn record(&mut self, name: &str, members: &[(&str, TypeId)]) -> TypeId {
        self.aggregate(AggregateKind::Struct, name, false, members)
    }

    fn packed_record(&mut self, name: &str, members: &[(&str, TypeId)]) -> TypeId {
        self.aggregate(AggregateKind::Struct, name, true, members)
    }

    fn aggregate(
        &mut self,
        kind: AggregateKind,
        name: &str,
        no_padding: bool,
        members: &[(&str, TypeId)],
    ) -> TypeId {
        let definition = self.aggregates.declare(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: self.next_fingerprint,
        });
        self.next_fingerprint += 1;
        let aggregate = self.aggregates.get_mut(definition).unwrap();
        aggregate.no_padding = no_padding;
        aggregate.publish_test_fields(
            members
                .iter()
                .map(|&(name, ty)| {
                    (
                        name.into(),
                        jai_semantic_model::test_fixtures::default_field(ty),
                        Vec::new(),
                    )
                })
                .collect(),
        );
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut self.aggregates,
            definition,
        );
        self.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    }

    fn signature_id(&mut self) -> SignatureId {
        let id = SignatureId(self.next_signature);
        self.next_signature += 1;
        id
    }

    fn builder(
        &mut self,
        parameters: &[TypeId],
        returns: &[TypeId],
        calling_convention: ExecutableCallingConvention,
    ) -> FunctionBuilder {
        FunctionBuilder::new(
            self.signature_id(),
            signature(parameters, returns, calling_convention),
        )
    }

    /// A function returning its only parameter.
    fn identity(
        &mut self,
        ty: TypeId,
        calling_convention: ExecutableCallingConvention,
    ) -> Function {
        let mut builder = self.builder(&[ty], &[ty], calling_convention);
        let entry = builder.create_block();
        let value = builder
            .add_block_parameter(entry, ty, ValueClass::Runtime)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    }

    /// A C-convention function passing its parameters to the external C
    /// function `callee` and returning its result.
    fn forwarder(&mut self, callee: &str, parameters: &[TypeId], returns: TypeId) -> Function {
        let callee_signature = self.signature_id();
        let mut builder = self.builder(parameters, &[returns], ExecutableCallingConvention::C);
        builder.register_signature(
            callee_signature,
            signature(parameters, &[returns], ExecutableCallingConvention::C),
        );
        let entry = builder.create_block();
        let arguments = parameters
            .iter()
            .map(|&ty| {
                builder
                    .add_block_parameter(entry, ty, ValueClass::Runtime)
                    .unwrap()
            })
            .collect();
        let results = builder
            .append_call(
                entry,
                Callee::Direct {
                    symbol: callee.into(),
                    signature: callee_signature,
                },
                arguments,
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values: results }, None)
            .unwrap();
        builder.finish().unwrap()
    }

    fn emit(&self, functions: &[(&str, &Function)]) -> NativeFixture {
        self.emit_for(Target::HOST, functions)
    }

    fn emit_for(&self, target: Target, functions: &[(&str, &Function)]) -> NativeFixture {
        LlvmModuleEmitter::new_with_aggregates(
            &self.types,
            &self.constants,
            &self.aggregates,
            &FrozenTarget::of(target),
        )
        .object_fixture(functions, &LlvmCodegenOptions::default())
        .unwrap()
    }

    fn sysv_and_host(&self, functions: &[(&str, &Function)]) -> (String, NativeFixture) {
        sysv_and_host(|target| self.emit_for(target, functions))
    }
}

/// On x64 SysV hosts inspect the same object we run. Elsewhere inspect
/// Linux x64 and also exercise both directions of the host's C ABI.
pub(super) fn sysv_and_host(emit: impl Fn(Target) -> NativeFixture) -> (String, NativeFixture) {
    let host = emit(Target::HOST);
    let sysv_ir = match Target::HOST {
        Target::LinuxX64 | Target::MacosX64 => host.ir.clone(),
        _ => emit(Target::LinuxX64).ir,
    };
    (sysv_ir, host)
}

fn signature(
    parameters: &[TypeId],
    returns: &[TypeId],
    calling_convention: ExecutableCallingConvention,
) -> ExecutableSignature {
    ExecutableSignature {
        parameters: parameters.to_vec(),
        returns: returns.to_vec(),
        calling_convention,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

/// Links a host object `ir` with a C program made of `declarations` and an `abi_checks`
/// entry that evaluates `checks` in order, runs it, and panics naming the
/// first check that does not hold.
pub(super) fn assert_c_checks(ir: &NativeFixture, declarations: &str, checks: &[&str]) {
    let root = jai_test_support::TestRoot::new("sysv-aggregate-abi");
    let module_object = root.join("module.o");
    std::fs::write(&module_object, &ir.object).unwrap();
    // The exit status is the 1-based index of the first failing check.
    let program = format!(
        "#include <stdint.h>\n{declarations}\nint abi_checks(void) {{\n{}    return 0;\n}}\n",
        checks
            .iter()
            .enumerate()
            .map(|(index, check)| format!("    if (!({check})) return {};\n", index + 1))
            .collect::<String>()
    );
    let checks_source = root.join("checks.c");
    let executable = root.join(format!("checks{}", std::env::consts::EXE_SUFFIX));
    if Target::HOST == Target::LinuxX64 {
        link_freestanding(&root, module_object, &checks_source, &executable, &program);
    } else {
        std::fs::write(
            &checks_source,
            format!("{program}\nint main(void) {{ return abi_checks(); }}\n"),
        )
        .unwrap();
        assert!(
            Command::new(jai_test_support::require_llvm_tool("clang"))
                .arg("-O0")
                .arg(&checks_source)
                .arg(&module_object)
                .arg("-o")
                .arg(&executable)
                .status()
                .unwrap()
                .success(),
            "clang rejected:\n{program}"
        );
    }

    let status = Command::new(&executable).status().unwrap();
    let Some(code) = status.code() else {
        panic!("checks program crashed ({status}):\n{program}");
    };
    if code != 0 {
        let failed = usize::try_from(code - 1)
            .ok()
            .and_then(|index| checks.get(index));
        match failed {
            Some(check) => panic!(
                "check {code} of {} failed: {check}\n{program}",
                checks.len()
            ),
            None => panic!("checks program exited with {code}:\n{program}"),
        }
    }
}

fn link_freestanding(
    root: &jai_test_support::TestRoot,
    module_object: std::path::PathBuf,
    checks_source: &std::path::Path,
    executable: &std::path::Path,
    program: &str,
) {
    let clang = jai_test_support::require_llvm_tool("clang");
    let checks_object = root.join("checks.o");
    std::fs::write(checks_source, program).unwrap();
    // The executable links no libc, so nothing provides `__stack_chk_fail`.
    let compiled = Command::new(&clang)
        .args(["-c", "-O0", "-fno-stack-protector"])
        .arg(checks_source)
        .arg("-o")
        .arg(&checks_object)
        .status()
        .unwrap();
    assert!(compiled.success(), "clang rejected:\n{program}");
    let startup_source = root.join("start.s");
    let startup_object = root.join("start.o");
    std::fs::write(
        &startup_source,
        ".text\n.globl _start\n_start:\n  call abi_checks\n  mov %eax, %edi\n  mov $60, %eax\n  syscall\n",
    )
    .unwrap();
    assert!(
        Command::new(&clang)
            .arg("-c")
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.extend([module_object, checks_object]);
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object);
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
}

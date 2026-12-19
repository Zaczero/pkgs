use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use jai_base::SourceRevision;
use jai_jir::{FunctionBuilder, HostEffectRequest, Terminator};
use jai_semantic_model::{
    ExecutableCallingConvention, ExecutableProviderDeclaration, ExecutableSignature,
    ExecutableSourceIdentity, ForeignCallShape, LinkerLibraryIdentity, ResolvedLibraryRequest,
    SelectedForeignLibrary, SelectedForeignProvider, SemanticUniverseId, Type,
};

use super::*;

pub(super) fn compile_shared(
    root: &jai_test_support::TestRoot,
    name: &str,
    source: &str,
    bridge: bool,
) -> PathBuf {
    let source_path = root.join(format!("{name}.c"));
    let library_name = format!("lib{name}{}", std::env::consts::DLL_SUFFIX);
    let library_path = root.join(&library_name);
    let exports =
        "#ifdef _WIN32\n#define EXPORT __declspec(dllexport)\n#else\n#define EXPORT\n#endif\n";
    std::fs::write(&source_path, format!("{exports}{source}")).expect("write native fixture");

    #[cfg(windows)]
    let mut command = Command::new(std::env::var_os("CC").unwrap_or_else(|| "clang.exe".into()));
    #[cfg(unix)]
    let mut command = Command::new(jai_test_support::require_host_tool("cc"));
    if cfg!(windows) {
        #[cfg(target_arch = "aarch64")]
        command.arg("--target=aarch64-pc-windows-msvc");
        // Observe the same UCRT errno as the calling process.
        command.args(["-shared", "-fuse-ld=lld", "-fms-runtime-lib=dll"]);
    } else if cfg!(target_os = "macos") {
        // Use the fixture's absolute install name, not a process-wide bridge name.
        command
            .arg("-dynamiclib")
            .arg("-install_name")
            .arg(&library_path);
    } else {
        // A basename SONAME can reuse another live fixture's bridge before
        // searching this directory. Pass the exact path, including any commas.
        command
            .args([
                "-shared", "-fPIC", "-pthread", "-Xlinker", "-soname", "-Xlinker",
            ])
            .arg(&library_path);
    }
    command.arg("-o").arg(&library_path).arg(&source_path);
    if bridge {
        command.arg("-L").arg(root.path()).arg("-lbridge");
    }
    let output = command.output().expect("spawn C shared-object compiler");
    assert!(
        output.status.success(),
        "C fixture {name} did not compile: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    library_path
}

pub(super) fn foreign_binding(
    path: &Path,
    symbol: &str,
    result: TypeId,
    file: u32,
) -> jai_semantic_model::ForeignBindingRequest {
    fixture_call(path, symbol, Vec::new(), result, file)
}

fn fixture_call(
    path: &Path,
    symbol: &str,
    parameters: Vec<TypeId>,
    result: TypeId,
    file: u32,
) -> jai_semantic_model::ForeignBindingRequest {
    let signature = ExecutableSignature {
        parameters: parameters.clone(),
        returns: vec![result],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    };
    fixture_provider(path, symbol, signature, file, SemanticUniverseId::fresh())
        .bind_call(ForeignCallShape::new(parameters, Some(result), None, false))
        .expect("bind fixture call")
}

pub(super) fn fixture_provider(
    path: &Path,
    symbol: &str,
    signature: ExecutableSignature,
    file: u32,
    universe: SemanticUniverseId,
) -> Arc<SelectedForeignProvider> {
    let owner = jai_test_support::standalone_owner(jai_base::FileId(file));
    let bytes: Arc<[u8]> = Arc::from(&b"foreign :: () -> u64 #foreign fixture;\n"[..]);
    let source_file = jai_base::SourceFile {
        id: owner.file,
        path: format!("cold-load-{file}.jai"),
        kind: jai_base::SourceKind::Physical,
        revision: SourceRevision(1),
        lines: jai_base::LineIndex::new(&bytes),
        source: bytes,
        origin: None,
    };
    let source = Arc::new(jai_base::SourceOriginSnapshot::new(
        owner.instance_fingerprint,
        source_file,
        &[],
    ));
    let source_identity = ExecutableSourceIdentity {
        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: owner.unit,
            instance: owner.instance_fingerprint,
        }),
        revision: SourceRevision(1),
    };
    let declaration = ExecutableProviderDeclaration {
        source: source_identity,
        declaration_slot: file,
        declaration_fingerprint: [file as u8; 32],
    };
    let library = SelectedForeignLibrary::select(
        universe,
        declaration,
        Arc::clone(&source),
        None,
        ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(path.to_owned())),
    )
    .expect("select fixture library");
    SelectedForeignProvider::select(
        universe,
        declaration,
        jai_semantic_model::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                owner.unit,
                jai_semantic_model::FileNamespaceId::Instance(owner.instance_fingerprint),
            )),
            owner.file,
        )
        .issue()
        .expect("test source has an available declaration identity")
        .declaration(),
        source,
        signature,
        library,
        symbol,
    )
    .expect("select fixture symbol")
}

pub(super) fn foreign_call_body(
    slot: u32,
    procedure_signature: jai_semantic_model::ExecutableSignature,
    result_type: TypeId,
    binding: jai_semantic_model::ForeignBindingRequest,
) -> Function {
    let mut builder = FunctionBuilder::new(SignatureId(slot), procedure_signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    return_from_foreign_call(&mut builder, entry, result_type, binding);
    builder.finish().unwrap()
}

fn return_from_foreign_call(
    builder: &mut FunctionBuilder,
    entry: jai_jir::BlockId,
    result_type: TypeId,
    binding: jai_semantic_model::ForeignBindingRequest,
) {
    let resume = builder.create_block();
    let result = builder
        .add_block_parameter(resume, result_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: HostEffectRequest::CallForeignByName { binding },
                arguments: Vec::new(),
                result: Some(result),
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            resume,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
}

fn result_u64(result: super::super::Outcome) -> u64 {
    let super::super::Outcome::Returned(values) = result else {
        panic!("cold-load fixture did not return");
    };
    u64::from_le_bytes(
        values
            .bytes(0)
            .expect("one returned value")
            .try_into()
            .expect("u64 result"),
    )
}

#[derive(Clone, Copy)]
enum CallbackInvocation {
    Named,
    Nested,
    Indirect,
    Echoed,
}

#[test]
fn native_callback_output_resumes_without_repeating_the_completed_call() {
    assert_callback_output_resumes(CallbackInvocation::Named);
}

#[test]
fn nested_native_callback_output_resumes_without_repeating_either_call() {
    run_isolated(
        &jai_test_support::child_test_path!(
            nested_native_callback_output_resumes_without_repeating_either_call
        ),
        || assert_callback_output_resumes(CallbackInvocation::Nested),
    );
}

#[test]
fn indirect_native_callback_output_resumes_and_forwards_the_retained_procedure() {
    assert_callback_output_resumes(CallbackInvocation::Indirect);
}

#[test]
fn typed_c_echo_preserves_the_unique_foreign_provider_across_reentry() {
    assert_callback_output_resumes(CallbackInvocation::Echoed);
}

fn indirect_callback_body(
    fixture: &mut Fixture,
    bodies: &mut Bodies,
    binding: &jai_semantic_model::ForeignBindingRequest,
    result_type: TypeId,
    echo: Option<&Path>,
) -> Function {
    let procedure_type = fixture.types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![result_type],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let foreign_signature = binding.provider().signature().clone();
    let helper_signature = signature(vec![procedure_type], vec![result_type, procedure_type]);
    let mut helper = FunctionBuilder::new(SignatureId(367), helper_signature.clone());
    helper.set_runtime(false);
    helper.register_signature(SignatureId(368), foreign_signature.clone());
    let block = helper.create_block();
    let procedure = helper
        .add_block_parameter(block, procedure_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    let mut values = helper
        .append_call(
            block,
            Callee::Indirect {
                value: procedure,
                signature: SignatureId(368),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    // Keep the selected procedure live across native suspension as well as
    // forwarding the native result through the helper's return window.
    values.push(procedure);
    helper
        .set_terminator(block, Terminator::Return { values }, None)
        .unwrap();
    bodies.functions.insert(key(367), helper.finish().unwrap());

    let mut entry = FunctionBuilder::new(
        SignatureId(364),
        signature(Vec::new(), vec![result_type, procedure_type]),
    );
    entry.set_runtime(false);
    entry.register_signature(SignatureId(367), helper_signature);
    entry.register_signature(SignatureId(368), foreign_signature);
    let block = entry.create_block();
    let procedure = entry
        .append_function_ref(
            block,
            procedure_type,
            binding.symbol().as_ref(),
            SignatureId(368),
            Some(jai_jir::ForeignProcedureLibrary {
                binding: binding.provider().bind_reference(),
                declaration: None,
            }),
            None,
        )
        .unwrap();
    bodies.calls.insert(
        (key(364), entry.last_instruction().unwrap()),
        DirectCallTarget::External,
    );
    let (block, procedure) = if let Some(path) = echo {
        let resume = entry.create_block();
        let result = entry
            .add_block_parameter(resume, procedure_type, jai_jir::ValueClass::Runtime)
            .unwrap();
        let binding = fixture_call(path, "echo_op", vec![procedure_type], procedure_type, 369);
        entry
            .set_terminator(
                block,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: HostEffectRequest::CallForeignByName { binding },
                    arguments: vec![procedure],
                    result: Some(result),
                    additional_results: Vec::new(),
                    resume,
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
        (resume, result)
    } else {
        (block, procedure)
    };
    let values = entry
        .append_call(
            block,
            Callee::Direct {
                symbol: "invoke_selected".into(),
                signature: SignatureId(367),
            },
            vec![procedure],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    bodies.calls.insert(
        (key(364), entry.last_instruction().unwrap()),
        DirectCallTarget::Body(key(367)),
    );
    entry
        .set_terminator(block, Terminator::Return { values }, None)
        .unwrap();
    entry.finish().unwrap()
}

fn assert_callback_output_resumes(invocation: CallbackInvocation) {
    use super::super::FaultSite;

    let nested = matches!(invocation, CallbackInvocation::Nested);
    let echoed = matches!(invocation, CallbackInvocation::Echoed);
    let indirect = echoed || matches!(invocation, CallbackInvocation::Indirect);
    let expected_calls = if nested { 2 } else { 1 };
    let terminator = FaultSite::Terminator(jai_jir::BlockId(0));
    let expected_trace = match invocation {
        CallbackInvocation::Named => vec![(364, terminator), (363, terminator)],
        CallbackInvocation::Nested => vec![(364, terminator), (366, terminator), (363, terminator)],
        CallbackInvocation::Indirect | CallbackInvocation::Echoed => vec![
            (364, FaultSite::Instruction(InstId(1))),
            (367, FaultSite::Instruction(InstId(0))),
            (363, terminator),
        ],
    };
    let root = jai_test_support::TestRoot::new("native-callback-output-resume");
    let library_path = compile_shared(
        &root,
        "output",
        r#"
#include <stdint.h>
typedef int64_t (*Callback)(void);
typedef uint64_t (*Op)(void);
EXPORT Op echo_op(Op value) { return value; }
static Callback callback;
static Callback inner;
static uint64_t calls;
EXPORT void set_callback(Callback value) { callback = value; }
EXPORT void set_inner(Callback value) { inner = value; }
EXPORT uint64_t invoke_callback(void) { ++calls; return (uint64_t) callback(); }
EXPORT uint64_t invoke_inner(void) { ++calls; return (uint64_t) inner(); }
EXPORT uint64_t call_count(void) { return calls; }
"#,
        false,
    );
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let u8_type = fixture.primitive(PrimitiveType::U8);
    let pointer_type = fixture.types.intern(Type::Pointer {
        pointee: u8_type,
        typed: true,
    });
    let opaque = fixture.types.intern(Type::Pointer {
        pointee: u8_type,
        typed: false,
    });
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(363),
        callback_output_body(&mut fixture, 363, &[b"native output"]),
    );
    let binding = foreign_binding(&library_path, "invoke_callback", u64_type, 364);
    let entry = if indirect {
        indirect_callback_body(
            &mut fixture,
            &mut bodies,
            &binding,
            u64_type,
            echoed.then_some(library_path.as_path()),
        )
    } else {
        foreign_call_body(
            364,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            binding.clone(),
        )
    };
    bodies.functions.insert(key(364), entry);
    bodies.functions.insert(
        key(365),
        foreign_call_body(
            365,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            foreign_binding(&library_path, "call_count", u64_type, 365),
        ),
    );
    if nested {
        let mut callback_signature = signature(Vec::new(), vec![u64_type]);
        callback_signature.calling_convention = ExecutableCallingConvention::C;
        bodies.functions.insert(
            key(366),
            foreign_call_body(
                366,
                callback_signature,
                u64_type,
                foreign_binding(&library_path, "invoke_inner", u64_type, 366),
            ),
        );
    }
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let inner = machine
        .procedure_address(&inputs, &key(363), "output_callback")
        .unwrap();
    let callback = if nested {
        machine
            .procedure_address(&inputs, &key(366), "nested_callback")
            .unwrap()
    } else {
        inner
    };
    let library = load_test_library(
        &mut machine,
        &ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(library_path.clone())),
    );
    let setter_signature = jai_ffi::NativeSignature::prepare(
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        "set_callback",
        &jai_ffi::NativeSignatureKey {
            calling_convention: ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![pointer_type],
            result: None,
            fixed_arguments: None,
            forced_sret: false,
        },
    )
    .unwrap();
    for (setter, address) in [("set_callback", callback), ("set_inner", inner)] {
        let setter = lookup_test_symbol(&mut machine, library, setter);
        // SAFETY: the provider accepts one contextless C () -> 64-bit integer callback.
        unsafe {
            jai_ffi::call(
                &setter_signature,
                setter,
                &[jai_ffi::FfiArgument::Scalar(jai_ffi::ScalarValue::pointer(
                    address,
                ))],
                0,
                &jai_ffi::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
    }
    let outcome = machine
        .run(
            Rc::clone(&inputs),
            &key(364),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    let super::super::Outcome::Effect { request, run } = outcome else {
        panic!("the completed native call retains its callback output");
    };
    assert_eq!(*request, jai_comptime_protocol::HostEffectRequest::Output {
        bytes: b"native output".to_vec(),
        error: false,
    });
    let trace = {
        let resident = machine.resident_run(&run).unwrap();
        let Some(super::super::exec::Pending::Deferred { trace, .. }) = &resident.core().pending
        else {
            panic!("native callback output retains its deferred source trace");
        };
        trace
            .iter()
            .map(|site| (site.body().clone(), site.site()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        trace,
        expected_trace
            .into_iter()
            .map(|(slot, site)| (key(slot), Some(site)))
            .collect::<Vec<_>>(),
        "each native invocation contributes its exact caller once"
    );
    let count = machine
        .run(
            Rc::clone(&inputs),
            &key(365),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    assert_eq!(result_u64(count), expected_calls);
    let returned = machine
        .resume_effect(
            inputs.as_ref(),
            run,
            jai_comptime_protocol::HostEffectResult::Output {
                bytes_written: b"native output".len() as u64,
            },
            None,
        )
        .unwrap();
    {
        // Returned values hold the machine world, including the loaded library.
        let super::super::Outcome::Returned(values) = returned else {
            panic!("the invocation and its helper must return");
        };
        assert_eq!(values.bytes(0).unwrap(), 37_u64.to_le_bytes());
        if indirect {
            let values = Arc::new(values);
            // Capture can recover an issued reference by address. Check the live
            // result first: the indirect call itself needs the original lease.
            use jai_memory::ReferenceObservation::Complete;

            use super::super::ReferenceInterpretation::{ForeignProcedure, NativePointer};
            let Complete(ForeignProcedure(live)) = values.image.values[1].reference(0..8).unwrap()
            else {
                panic!("the live procedure lost its provider before capture");
            };
            assert!(Arc::ptr_eq(&live.provider, binding.provider()));
            let projection = values.projection(1).unwrap();
            let capture = projection.capture_storage().unwrap();
            let [reference] = capture.snapshot().references() else {
                panic!("the helper must forward the rich selected procedure, not just its address");
            };
            let super::super::ReferenceInterpretation::ForeignProcedure(reference) =
                &reference.interpretation
            else {
                panic!("the selected foreign procedure must retain its provider and library lease");
            };
            assert!(Arc::ptr_eq(&reference.provider, binding.provider()));
            assert!(reference.same_binding(live));
            if echoed {
                let unknown = lookup_test_symbol(&mut machine, library, "call_count")
                    .address()
                    .as_u64();
                let assert_native = |ty, address: u64| {
                    let imported = super::super::foreign_values::import_value(
                        &machine,
                        &fixture.image(),
                        ty,
                        &address.to_ne_bytes(),
                    )
                    .unwrap();
                    assert!(matches!(
                        imported.representation().reference(0..8).unwrap(),
                        Complete(NativePointer)
                    ));
                };
                let address = live.symbol.address().as_u64();
                assert_native(opaque, address);
                assert_native(projection.ty(), unknown);
                // A distinct declaration of this same symbol removes unique issuance.
                let other = foreign_binding(&library_path, "invoke_callback", u64_type, 370);
                let mut alias = live.clone();
                alias.provider = Arc::clone(other.provider());
                machine
                    .memory
                    .register_issued_reference(address, ForeignProcedure(alias));
                assert_native(projection.ty(), address);
            }
            assert_eq!(
                values.bytes(1).unwrap(),
                reference.symbol.address().as_u64().to_le_bytes(),
            );
        }
    }
    let count = machine
        .run(
            inputs,
            &key(365),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    assert_eq!(result_u64(count), expected_calls);
    close_test_machine(machine);
}

#[test]
fn ordinary_cold_foreign_calls_resume_once_through_their_result_blocks() {
    let root = jai_test_support::TestRoot::new("ordinary-cold-foreign-resume");
    let library = compile_shared(
        &root,
        "counter",
        r#"
#include <stdint.h>
static uint64_t calls;
EXPORT uint64_t advance(void) { return ++calls * 37; }
EXPORT uint64_t call_count(void) { return calls; }
"#,
        false,
    );
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(358),
        foreign_call_body(
            358,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            foreign_binding(&library, "advance", u64_type, 358),
        ),
    );
    bodies.functions.insert(
        key(359),
        foreign_call_body(
            359,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            foreign_binding(&library, "call_count", u64_type, 359),
        ),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    for expected in [37, 74] {
        let result = machine
            .run(
                Rc::clone(&inputs),
                &key(358),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap();
        assert_eq!(result_u64(result), expected);
    }
    let count = machine
        .run(
            inputs,
            &key(359),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    assert_eq!(result_u64(count), 2);
    close_test_machine(machine);
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
#[test]
fn cold_load_and_lookup_preserve_the_native_callers_errno() {
    assert_cold_loader_errno(false);
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
#[test]
fn cold_foreign_address_preserves_the_native_callers_errno() {
    assert_cold_loader_errno(true);
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
fn assert_cold_loader_errno(take_address: bool) {
    let root = jai_test_support::TestRoot::new("vm-cold-loader-errno");
    let setter = compile_shared(
        &root,
        "bridge",
        "#include <stdint.h>\n#include <errno.h>\n\
         static _Thread_local uint64_t value;\n\
         uint64_t read_probe_tls(void) { return value; }\n\
         uint64_t set_probe_errno(void) {\n\
           uint32_t csr=0x3fc0; value=0x44; errno=73;\n\
           __asm__ volatile(\"ldmxcsr %0\" : : \"m\"(csr) : \"memory\"); return 17;\n\
         }\n",
        false,
    );
    let reader = compile_shared(
        &root,
        "reader",
        "#include <stdint.h>\n#include <errno.h>\n\
         extern uint64_t read_probe_tls(void);\n\
         static uint32_t incoming; static uint64_t tls;\n\
         __attribute__((constructor)) static void initialize(void) {\n\
           uint32_t csr; __asm__ volatile(\"stmxcsr %0\" : \"=m\"(csr));\n\
           incoming=csr & ~63u; tls=read_probe_tls(); errno=99;\n\
           csr=0x5f80; __asm__ volatile(\"ldmxcsr %0\" : : \"m\"(csr) : \"memory\");\n\
         }\n\
         uint64_t read_probe_errno(void) {\n\
           uint32_t csr; __asm__ volatile(\"stmxcsr %0\" : \"=m\"(csr));\n\
           return ((uint64_t)incoming << 48) | ((uint64_t)(csr & ~63u) << 32) | (tls << 8) | (uint64_t)errno;\n\
         }\n",
        true,
    );
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let mut builder = FunctionBuilder::new(SignatureId(381), signature(Vec::new(), vec![u64_type]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let after_setter = builder.create_block();
    let after_reader = builder.create_block();
    let ignored = builder
        .add_block_parameter(after_setter, u64_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = builder
        .add_block_parameter(after_reader, u64_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    let mut bodies = Bodies::default();
    let read = foreign_binding(&reader, "read_probe_errno", u64_type, 383);
    if take_address {
        // Force the constructor during address resolution, before the call
        // snapshots errno. The same reader then observes the slot on entry.
        let u8_type = fixture.primitive(PrimitiveType::U8);
        let pointer_type = fixture.types.intern(Type::Pointer {
            pointee: u8_type,
            typed: true,
        });
        builder.register_signature(SignatureId(383), read.provider().signature().clone());
        builder
            .append_function_ref(
                after_setter,
                pointer_type,
                read.symbol().as_ref(),
                SignatureId(383),
                Some(jai_jir::ForeignProcedureLibrary {
                    binding: read.provider().bind_reference(),
                    declaration: None,
                }),
                None,
            )
            .unwrap();
        bodies.calls.insert(
            (key(381), builder.last_instruction().unwrap()),
            DirectCallTarget::External,
        );
    }
    for (block, resume, value, binding) in [
        (
            entry,
            after_setter,
            ignored,
            foreign_binding(&setter, "set_probe_errno", u64_type, 382),
        ),
        (after_setter, after_reader, result, read),
    ] {
        builder
            .set_terminator(
                block,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: HostEffectRequest::CallForeignByName { binding },
                    arguments: Vec::new(),
                    result: Some(value),
                    additional_results: Vec::new(),
                    resume,
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
    }
    builder
        .set_terminator(
            after_reader,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(381), builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    // Keep a different bridge live first. A basename dependency would read
    // its sentinel rather than the TLS written by this test's setter.
    let other = jai_test_support::TestRoot::new("vm-other-bridge");
    let decoy = compile_shared(
        &other,
        "bridge",
        "#include <stdint.h>\nuint64_t read_probe_tls(void) { return 0x55; }",
        false,
    );
    let _decoy = load_test_library(
        &mut machine,
        &ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(decoy)),
    );
    let returned = machine
        .run(
            bodies.execution_inputs(&fixture.image()),
            &key(381),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    assert_eq!(
        result_u64(returned),
        (0x3FC0u64 << 48) | (0x5F80u64 << 32) | (0x44 << 8) | 73,
        "constructor state, entering-thread TLS, final FP and preserved callee errno"
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
#[test]
fn constructor_reentry_into_its_loading_library_fails_at_the_callback_source() {
    // A Jai callback that resolves the library whose constructor is
    // currently running must report the compiler-created load cycle rather than
    // observe a partially initialized export.
    let root = jai_test_support::TestRoot::new("vm-cold-constructor-same-library");
    let bridge = compile_shared(
        &root,
        "bridge",
        r#"
#include <stdint.h>
typedef uint64_t (*Callback)(uint64_t);
static Callback callback;
void set_callback(Callback value) { callback = value; }
uint64_t invoke_callback(uint64_t value) {
    return callback ? callback(value) : UINT64_MAX;
}
"#,
        false,
    );
    let outer = compile_shared(
        &root,
        "outer",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(uint64_t);
static int initialized;
static uint64_t constructors, callback_result, constructor_controls, after_callback_controls;
__attribute__((constructor)) static void call_jai(void) {
    uint32_t csr;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    constructor_controls = csr & ~63u;
    csr = 0x3fc0;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
    ++constructors;
    callback_result = invoke_callback(41);
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    after_callback_controls = csr & ~63u;
    csr = 0x5f80;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
    initialized = 1;
}
uint64_t reentry_probe(void) { return initialized ? 73 : 11; }
uint64_t outer_value(void) { return initialized ? 81 : 0; }
uint64_t constructor_count(void) { return constructors; }
uint64_t constructor_observation(void) {
    return (callback_result << 32) | (constructor_controls << 16) | after_callback_controls;
}
"#,
        true,
    );

    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let u8_type = fixture.primitive(PrimitiveType::U8);
    let pointer_type = fixture.types.intern(Type::Pointer {
        pointee: u8_type,
        typed: true,
    });
    let callback_key = key(356);
    let entry_key = key(357);
    let callback_binding = foreign_binding(&outer, "reentry_probe", u64_type, 356);
    let entry_binding = foreign_binding(&outer, "outer_value", u64_type, 357);
    let mut callback_signature = signature(Vec::new(), vec![u64_type]);
    callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        callback_key.clone(),
        foreign_call_body(356, callback_signature, u64_type, callback_binding),
    );
    bodies.functions.insert(
        entry_key.clone(),
        foreign_call_body(
            357,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            entry_binding,
        ),
    );
    bodies.functions.insert(
        key(358),
        foreign_call_body(
            358,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            foreign_binding(&outer, "constructor_count", u64_type, 358),
        ),
    );
    bodies.functions.insert(
        key(359),
        foreign_call_body(
            359,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            foreign_binding(&outer, "constructor_observation", u64_type, 359),
        ),
    );

    let mut machine = Machine::new().expect("machine");
    let inputs = bodies.execution_inputs(&fixture.image());
    let callback_address = machine
        .procedure_address(&inputs, &callback_key, "same_library_constructor_callback")
        .expect("publish Jai callback");
    let bridge_id = load_test_library(
        &mut machine,
        &ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(bridge)),
    );
    let setter = lookup_test_symbol(&mut machine, bridge_id, "set_callback");
    let setter_signature = jai_ffi::NativeSignature::prepare(
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        "set_callback",
        &jai_ffi::NativeSignatureKey {
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![pointer_type],
            result: None,
            fixed_arguments: None,
            forced_sret: false,
        },
    )
    .expect("prepare callback setter signature");
    // SAFETY: `set_callback` accepts one C function pointer with this ABI.
    unsafe {
        jai_ffi::call(
            &setter_signature,
            setter,
            &[jai_ffi::FfiArgument::Scalar(jai_ffi::ScalarValue::pointer(
                callback_address,
            ))],
            0,
            &jai_ffi::NativeEnvironment::ordinary(),
        )
    }
    .expect("install callback before the cold load");

    let input = start_input(Rc::clone(&inputs), entry_key.clone());
    let activation = machine.prepare_start(input.clone()).unwrap();
    assert!(matches!(
        machine.start(&activation, input, &[]).unwrap(),
        super::super::ActivationStop::Failed
    ));
    let fault = activation.observe(&machine).unwrap().fault.unwrap();
    assert!(fault.message.contains("in progress"), "{}", fault.message);
    assert!(
        fault.trace.iter().any(|site| site.body() == &callback_key),
        "the cycle diagnostic must retain its callback source: {:?}",
        fault.trace
    );
    assert_eq!(
        activation.native_fp(&machine).unwrap().unwrap().mxcsr() & !63,
        0x5F80,
        "the actual loader return is captured before reporting the callback fault"
    );
    let returned = machine
        .run(
            Rc::clone(&inputs),
            &entry_key,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("the returned native handle was committed before reporting the callback fault");
    assert_eq!(result_u64(returned), 81);
    let count = machine
        .run(
            Rc::clone(&inputs),
            &key(358),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    assert_eq!(
        result_u64(count),
        1,
        "the completed constructor was not replayed"
    );
    let observation = machine
        .run(
            inputs,
            &key(359),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    assert_eq!(
        result_u64(observation),
        (0x1F80u64 << 16) | 0x3FC0,
        "the constructor observes default input and receives the callback's zero result without an FP reset"
    );
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[test]
// A provider constructor can synchronously enter a Jai callback that
// performs an independent nested cold lookup on the originating thread.
fn cold_constructor_callback_reenters_jai_and_performs_a_nested_cold_lookup() {
    run_isolated(
        &jai_test_support::child_test_path!(
            cold_constructor_callback_reenters_jai_and_performs_a_nested_cold_lookup
        ),
        || assert_cold_constructor_reentry(ConstructorLookup::Call),
    );
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[test]
fn cold_foreign_address_constructor_reenters_jai_and_performs_a_nested_lookup() {
    run_isolated(
        &jai_test_support::child_test_path!(
            cold_foreign_address_constructor_reenters_jai_and_performs_a_nested_lookup
        ),
        || assert_cold_constructor_reentry(ConstructorLookup::Address),
    );
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[test]
fn cold_elsewhere_in_constructor_callback_preserves_prior_output_once() {
    run_isolated(
        &jai_test_support::child_test_path!(
            cold_elsewhere_in_constructor_callback_preserves_prior_output_once
        ),
        || assert_cold_constructor_reentry(ConstructorLookup::NestedData),
    );
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
enum ConstructorLookup {
    Call,
    Address,
    NestedData,
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
fn assert_cold_constructor_reentry(lookup: ConstructorLookup) {
    use std::fmt::Write;
    use std::os::unix::ffi::OsStrExt;
    let take_address = matches!(lookup, ConstructorLookup::Address);
    let root = jai_test_support::TestRoot::new("vm-cold-constructor-reentry");
    let nested_marker = root.join("nested-constructor-ran");
    let mut marker_literal = String::new();
    for byte in nested_marker.as_os_str().as_bytes() {
        write!(marker_literal, "\\{byte:03o}").unwrap();
    }
    let bridge = compile_shared(
        &root,
        "bridge",
        r#"
#include <stdint.h>
typedef uint64_t (*Callback)(void);
static Callback callback;
static _Thread_local uint64_t thread_value;
void set_thread_value(uint64_t value) { thread_value = value; }
uint64_t read_thread_value(void) { return thread_value; }
void set_callback(Callback value) { callback = value; }
uint64_t invoke_callback(void) {
    return callback ? callback() : UINT64_MAX;
}
"#,
        false,
    );
    let nested = compile_shared(
        &root,
        "nested",
        &format!(
            r#"
#include <stdint.h>
#include <fcntl.h>
#include <unistd.h>
extern uint64_t read_thread_value(void);
uint64_t nested_cell;
__attribute__((constructor)) static void record_load(void) {{
    nested_cell = read_thread_value();
    int fd = open("{}", O_CREAT | O_WRONLY | O_APPEND, 0600);
    if (fd >= 0) {{ (void) write(fd, "N", 1); close(fd); }}
}}
uint64_t nested_lookup(void) {{ return read_thread_value(); }}
"#,
            marker_literal
        ),
        true,
    );
    let outer = compile_shared(
        &root,
        "outer",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(void);
extern void set_thread_value(uint64_t);
static uint64_t constructor_result;
__attribute__((constructor)) static void call_jai(void) {
    set_thread_value(73);
    constructor_result = invoke_callback();
}
uint64_t outer_value(void) { return constructor_result; }
"#,
        true,
    );

    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let u8_type = fixture.primitive(PrimitiveType::U8);
    let pointer_type = fixture.types.intern(Type::Pointer {
        pointee: u8_type,
        typed: true,
    });
    let callback_key = key(354);
    let entry_key = key(355);
    let callback_binding = foreign_binding(&nested, "nested_lookup", u64_type, 354);
    let entry_binding = foreign_binding(&outer, "outer_value", u64_type, 355);
    let mut callback_signature = signature(Vec::new(), vec![u64_type]);
    callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut bodies = Bodies::default();
    let mut callback = FunctionBuilder::new(SignatureId(354), callback_signature);
    callback.set_runtime(false);
    let entry = callback.create_block();
    let nested_call = callback.create_block();
    let output = HostEffectRequest::Output {
        bytes: b"from the cold constructor".to_vec(),
        error: false,
    };
    callback
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: output.clone(),
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume: nested_call,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    if matches!(lookup, ConstructorLookup::NestedData) {
        // First touch must be inside the callback: the outer constructor has
        // only just installed the thread-local value copied into nested_cell.
        let identity = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(nested));
        let library = jai_jir::ExternalDataLibrary {
            provider: callback_binding.provider().declaration(),
            host: identity.clone(),
            identity,
            declaration: jai_base::DiagnosticSourceSpan::new(
                Arc::clone(callback_binding.library().source()),
                jai_base::TextRange::new(0, 7),
            )
            .unwrap(),
            dll_import: false,
        };
        let cell = callback.add_external_place(u64_type, 8, "nested_cell", Some(Arc::new(library)));
        let value = callback.append_load(nested_call, cell, None).unwrap();
        callback
            .set_terminator(
                nested_call,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
    } else {
        return_from_foreign_call(&mut callback, nested_call, u64_type, callback_binding);
    }
    bodies
        .functions
        .insert(callback_key.clone(), callback.finish().unwrap());
    let entry_body = if take_address {
        let mut builder =
            FunctionBuilder::new(SignatureId(355), signature(Vec::new(), vec![pointer_type]));
        builder.set_runtime(false);
        let mut foreign_signature = signature(Vec::new(), vec![u64_type]);
        foreign_signature.calling_convention = ExecutableCallingConvention::C;
        builder.register_signature(SignatureId(1355), foreign_signature);
        let entry = builder.create_block();
        let address = builder
            .append_function_ref(
                entry,
                pointer_type,
                "outer_value",
                SignatureId(1355),
                Some(jai_jir::ForeignProcedureLibrary {
                    binding: entry_binding,
                    declaration: None,
                }),
                None,
            )
            .unwrap();
        bodies.calls.insert(
            (entry_key.clone(), builder.last_instruction().unwrap()),
            DirectCallTarget::External,
        );
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![address],
                },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    } else {
        foreign_call_body(
            355,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            entry_binding,
        )
    };
    bodies.functions.insert(entry_key.clone(), entry_body);

    let mut machine = Machine::new().expect("machine");
    let inputs = bodies.execution_inputs(&fixture.image());
    let callback_address = machine
        .procedure_address(&inputs, &callback_key, "cold_constructor_callback")
        .expect("publish Jai callback");
    let bridge_id = load_test_library(
        &mut machine,
        &ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(bridge)),
    );
    let setter = lookup_test_symbol(&mut machine, bridge_id, "set_callback");
    let setter_signature = jai_ffi::NativeSignature::prepare(
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        "set_callback",
        &jai_ffi::NativeSignatureKey {
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![pointer_type],
            result: None,
            fixed_arguments: None,
            forced_sret: false,
        },
    )
    .expect("prepare callback setter signature");
    // SAFETY: `set_callback` accepts one C function pointer with this ABI.
    unsafe {
        jai_ffi::call(
            &setter_signature,
            setter,
            &[jai_ffi::FfiArgument::Scalar(jai_ffi::ScalarValue::pointer(
                callback_address,
            ))],
            0,
            &jai_ffi::NativeEnvironment::ordinary(),
        )
    }
    .expect("install Jai callback before the cold load");

    let result = machine
        .run(
            Rc::clone(&inputs),
            &entry_key,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("run cold foreign call");
    let super::super::Outcome::Effect { request, run } = result else {
        panic!("the cold constructor's callback leaves output with the invoking run");
    };
    assert_eq!(*request, output);
    assert_eq!(
        std::fs::read(&nested_marker).expect("nested DSO constructor marker"),
        b"N",
        "native execution finished before returning the deferred output"
    );
    let result = machine
        .resume_effect(
            inputs.as_ref(),
            run,
            jai_comptime_protocol::HostEffectResult::Output {
                bytes_written: b"from the cold constructor".len() as u64,
            },
            None,
        )
        .expect("deliver the constructor's output without replaying the native call");
    assert!(machine.execution_policy().take_callback_output().is_empty());
    let value = if take_address {
        let address = result_u64(result);
        // SAFETY: outer_value is the selected contextless C () -> u64 export.
        let function: unsafe extern "C" fn() -> u64 = unsafe { std::mem::transmute(address) };
        let returned = machine
            .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
                // SAFETY: the selected C export has the signature above and
                // the loaded library remains retained during the call.
                unsafe { function() }
            })
            .unwrap();
        assert!(returned.trap.is_none());
        returned.value
    } else {
        result_u64(result)
    };
    assert_eq!(
        value, 73,
        "the callback must resolve the nested export on the constructor thread"
    );
}

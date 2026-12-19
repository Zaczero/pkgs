use super::super::{ActivationStop, ResumeInput, ResumeRequest};
use super::cold_load::{compile_shared, foreign_binding, foreign_call_body};
use super::*;

fn parked_body(
    setter_path: &std::path::Path,
    observer_path: &std::path::Path,
    word: TypeId,
    slot: u32,
    setter: &str,
) -> Function {
    let mut builder = FunctionBuilder::new(SignatureId(slot), signature(Vec::new(), vec![word]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let parked = builder.create_block();
    let resume = builder.create_block();
    let returned = builder.create_block();
    let ignored = builder
        .add_block_parameter(parked, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = builder
        .add_block_parameter(returned, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_jir::HostEffectRequest::CallForeignByName {
                    binding: foreign_binding(setter_path, setter, word, slot),
                },
                arguments: Vec::new(),
                result: Some(ignored),
                additional_results: Vec::new(),
                resume: parked,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            parked,
            Terminator::Suspend {
                dependency: "fp-ready".into(),
                resume,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            resume,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_jir::HostEffectRequest::CallForeignByName {
                    binding: foreign_binding(observer_path, "observe", word, slot + 20),
                },
                arguments: Vec::new(),
                result: Some(result),
                additional_results: Vec::new(),
                resume: returned,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            returned,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

#[cfg(target_arch = "x86_64")]
mod arch {
    pub(super) const DEFAULT: u64 = 0x1F80;
    pub(super) const DOWN: u64 = 0x3FC0;
    pub(super) const UP: u64 = 0x5F80;
    pub(super) const CONTROL_MASK: u64 = 0xFFFF_FFC0;

    pub(super) fn registers(snapshot: jai_ffi::NativeFpSnapshot) -> (u64, u64) {
        (
            u64::from(snapshot.mxcsr()),
            u64::from(snapshot.x87_status()),
        )
    }
}

#[cfg(target_arch = "aarch64")]
mod arch {
    pub(super) const DEFAULT: u64 = 0;
    // Include flush-to-zero so leaking guest controls into VM arithmetic is observable.
    pub(super) const DOWN: u64 = (1 << 24) | (2 << 22);
    pub(super) const UP: u64 = 1 << 22;
    pub(super) const CONTROL_MASK: u64 = 0xFFFF_FFFF;

    pub(super) fn registers(snapshot: jai_ffi::NativeFpSnapshot) -> (u64, u64) {
        (snapshot.fpcr(), snapshot.fpsr())
    }
}

use arch::*;

fn compile_fp(root: &jai_test_support::TestRoot) -> std::path::PathBuf {
    compile_shared(
        root,
        "fp",
        r#"
#include <stdint.h>
static unsigned calls;
#if defined(__aarch64__)
EXPORT uint64_t read_current(void) {
    uint64_t fpcr;
    __asm__ volatile("mrs %0, fpcr" : "=r"(fpcr));
    return fpcr;
}
EXPORT uint64_t observe(void) {
    uint64_t fpsr;
    __asm__ volatile("mrs %0, fpsr" : "=r"(fpsr));
    return read_current() | ((fpsr & 1) << 32) | ((uint64_t)calls << 40);
}
EXPORT uint64_t down(void) {
    uint64_t fpcr = (1 << 24) | (2 << 22), invalid = 1;
    ++calls;
    __asm__ volatile("msr fpcr, %0; msr fpsr, %1" : : "r"(fpcr), "r"(invalid) : "memory");
    return 0;
}
EXPORT uint64_t up(void) {
    uint64_t fpcr = 1 << 22;
    ++calls;
    __asm__ volatile("msr fpcr, %0; msr fpsr, xzr" : : "r"(fpcr) : "memory");
    return 0;
}
#else
EXPORT uint64_t read_current(void) {
    uint32_t csr; __asm__ volatile("stmxcsr %0" : "=m"(csr)); return csr;
}
EXPORT uint64_t observe(void) {
    uint32_t csr; uint16_t sw;
    __asm__ volatile("stmxcsr %0; fnstsw %1" : "=m"(csr), "=m"(sw));
    return (csr & ~63u) | ((uint64_t)(sw & 1) << 32) | ((uint64_t)calls << 40);
}

EXPORT uint64_t down(void) {
    uint32_t csr=0x3fc0; ++calls;
    __asm__ volatile("ldmxcsr %0; fldz; fldz; fdivp; fstp %%st(0)" : : "m"(csr) : "st","memory");
    return 0;
}
EXPORT uint64_t up(void) {
    uint32_t csr=0x5f80; ++calls;
    __asm__ volatile("ldmxcsr %0; fnclex" : : "m"(csr) : "memory");
    return 0;
}
#endif
EXPORT uint64_t set_up(void) {
    up();
    return 73;
}
EXPORT uint64_t invoke(uint64_t (*callback)(void)) {
    down();
    uint64_t result = callback();
    return (result << 32) | read_current();
}
"#,
        false,
    )
}

// Even with the provider resident, the callback's first symbol lookup can
// legitimately fail while another test owns the process-wide loader. Run
// the fixture in its own process without pre-resolving the getter or setter.
// The VM keeps loaded providers resident. Windows cannot delete a mapped DLL,
// so the parent owns the directory until the child running the check exits.
fn with_fp_library(test: &str, check: impl FnOnce(std::path::PathBuf)) {
    const CHILD_LIBRARY: &str = "JAI_VM_FP_CHILD_LIBRARY";
    const COMPLETED: &str = "VM floating-point check completed";
    if let Some(path) = std::env::var_os(CHILD_LIBRARY) {
        check(path.into());
        println!("{COMPLETED}");
        return;
    }
    let root = jai_test_support::TestRoot::new("vm-floating-point");
    let library = compile_fp(&root);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD_LIBRARY, library)
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains(COMPLETED),
        "{output:?}"
    );
}

#[test]
fn interleaved_suspended_activations_retain_controls_and_invalid_status() {
    with_fp_library(
        &jai_test_support::child_test_path!(
            interleaved_suspended_activations_retain_controls_and_invalid_status
        ),
        check_suspended_activations,
    );
}

fn check_suspended_activations(library: std::path::PathBuf) {
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U64);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(701), parked_body(&library, &library, word, 701, "down"));
    bodies
        .functions
        .insert(key(702), parked_body(&library, &library, word, 702, "up"));
    bodies.functions.insert(
        key(703),
        foreign_call_body(
            703,
            signature(Vec::new(), vec![word]),
            word,
            foreign_binding(&library, "observe", word, 703),
        ),
    );
    let double = fixture.primitive(PrimitiveType::F64);
    let mut arithmetic =
        FunctionBuilder::new(SignatureId(704), signature(vec![double], vec![double]));
    arithmetic.set_runtime(false);
    let entry = arithmetic.create_block();
    let value = arithmetic
        .add_block_parameter(entry, double, jai_jir::ValueClass::Runtime)
        .unwrap();
    let sum = arithmetic
        .append_binary(
            entry,
            double,
            value,
            value,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    arithmetic
        .set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    bodies
        .functions
        .insert(key(704), arithmetic.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let first_input = start_input(Rc::clone(&inputs), key(701));
    let first = machine.prepare_start(first_input.clone()).unwrap();
    let second_input = start_input(Rc::clone(&inputs), key(702));
    let second = machine.prepare_start(second_input.clone()).unwrap();
    assert!(matches!(
        machine.start(&first, first_input, &[]).unwrap(),
        ActivationStop::Dependency(_)
    ));
    assert!(matches!(
        machine.start(&second, second_input, &[]).unwrap(),
        ActivationStop::Dependency(_)
    ));
    let first_snapshot = first.native_fp(&machine).unwrap().unwrap();
    let second_snapshot = second.native_fp(&machine).unwrap().unwrap();
    for (snapshot, expected, invalid) in [(first_snapshot, DOWN, 1), (second_snapshot, UP, 0)] {
        let (controls, status) = registers(snapshot);
        assert_eq!(controls & CONTROL_MASK, expected);
        assert_eq!(status & 1, invalid);
    }
    // A parked guest snapshot is not the thread's ordinary arithmetic mode.
    for snapshot in [
        first_snapshot,
        jai_ffi::NativeEnvironment::ordinary().snapshot(),
    ] {
        let numeric = machine
            .prepare_callback_activation(
                inputs.executable_product(&key(704)),
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
                snapshot,
            )
            .unwrap();
        let stop = machine
            .start(&numeric, numeric.prepared_input(&machine), &[
                super::super::ExecutionArgument::scalar(&1_u64.to_ne_bytes()).unwrap(),
            ])
            .unwrap();
        assert!(matches!(stop, ActivationStop::Returned));
        assert_eq!(
            numeric
                .observe(&machine)
                .unwrap()
                .returned
                .unwrap()
                .bytes(0)
                .unwrap(),
            2_u64.to_ne_bytes()
        );
    }
    assert!(
        machine
            .advance(&first, ResumeRequest {
                expected_program: None,
                input: ResumeInput::ApplyCapturedReply,
            })
            .is_err()
    );
    assert_eq!(
        registers(first.native_fp(&machine).unwrap().unwrap()),
        registers(first_snapshot)
    );
    for (activation, expected) in [(&first, DOWN | (1u64 << 32)), (&second, UP)] {
        assert!(matches!(
            machine
                .advance(activation, ResumeRequest {
                    expected_program: None,
                    input: ResumeInput::Dependency,
                })
                .unwrap(),
            ActivationStop::Returned
        ));
        let result = activation.observe(&machine).unwrap().returned.unwrap();
        let result = u64::from_le_bytes(result.bytes(0).unwrap().try_into().unwrap());
        assert_eq!(
            result,
            expected | (2u64 << 40),
            "setters must not replay on resume"
        );
    }
    let fresh = machine
        .prepare_start(start_input(Rc::clone(&inputs), key(703)))
        .unwrap();
    assert!(fresh.native_fp(&machine).unwrap().is_none());
    assert!(matches!(
        machine
            .start(&fresh, fresh.prepared_input(&machine), &[])
            .unwrap(),
        ActivationStop::Returned
    ));
    let result = fresh.observe(&machine).unwrap().returned.unwrap();
    let result = u64::from_le_bytes(result.bytes(0).unwrap().try_into().unwrap());
    assert_eq!(
        result,
        DEFAULT | (2u64 << 40),
        "fresh producers begin at the defined profile"
    );
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
#[test]
fn cold_source_library_uses_the_resumed_activations_floating_point_state() {
    let root = jai_test_support::TestRoot::new("vm-floating-point-cold-library");
    let setter = compile_shared(
        &root,
        "setter",
        r#"
#include <stdint.h>
uint64_t down(void) {
    uint32_t csr = 0x3fc0;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
    return 0;
}
"#,
        false,
    );
    let provider = compile_shared(
        &root,
        "provider",
        r#"
#include <stdint.h>
static uint32_t incoming;
__attribute__((constructor)) static void initialize(void) {
    uint32_t csr;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    incoming = csr & ~63u;
    csr = 0x5f80;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
}
uint64_t observe(void) {
    uint32_t csr;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    return ((uint64_t)incoming << 32) | (csr & ~63u);
}
"#,
        false,
    );
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U64);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(705), parked_body(&setter, &provider, word, 705, "down"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let input = start_input(Rc::clone(&inputs), key(705));
    let activation = machine.prepare_start(input.clone()).unwrap();
    assert!(matches!(
        machine.start(&activation, input, &[]).unwrap(),
        ActivationStop::Dependency(_)
    ));
    assert_eq!(
        activation.native_fp(&machine).unwrap().unwrap().mxcsr() & !63,
        0x3FC0
    );
    assert!(matches!(
        machine
            .advance(&activation, ResumeRequest {
                expected_program: None,
                input: ResumeInput::Dependency,
            },)
            .unwrap(),
        ActivationStop::Returned
    ));
    let result = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(
        u64::from_le_bytes(result.bytes(0).unwrap().try_into().unwrap()),
        (0x3FC0u64 << 32) | 0x5F80
    );
    assert_eq!(
        activation.native_fp(&machine).unwrap().unwrap().mxcsr() & !63,
        0x5F80
    );
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
#[test]
fn cancelled_cold_load_retains_native_custody_after_its_wait_is_abandoned() {
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    struct ReleaseOnDrop(UnixStream);
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            // A closed peer no longer needs releasing; do not panic in cleanup.
            drop(self.0.write_all(b"R"));
        }
    }

    let root = jai_test_support::TestRoot::new("vm-cold-loader-cancel");
    let (mut entered, native_entered) = UnixStream::pair().unwrap();
    let (release_stream, native_release) = UnixStream::pair().unwrap();
    entered
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let marker = root.join("constructor-completed");
    let setter = compile_shared(
        &root,
        "setter",
        r#"
#include <stdint.h>
uint64_t down(void) {
    uint32_t csr=0x3fc0;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
    return 0;
}
"#,
        false,
    );
    let provider = compile_shared(
        &root,
        "provider",
        &format!(
            r#"
#include <stdint.h>
#include <unistd.h>
#include <fcntl.h>
__attribute__((constructor)) static void initialize(void) {{
    uint32_t csr; char byte;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    csr &= ~63u;
    if (write({}, &csr, sizeof(csr)) != sizeof(csr) || read({}, &byte, 1) != 1) return;
    int fd=open({:?}, O_WRONLY|O_CREAT|O_APPEND, 0600);
    if (fd >= 0) {{ (void)write(fd, "C", 1); (void)close(fd); }}
    csr=0x5f80;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
}}
uint64_t observe(void) {{ return 73; }}
"#,
            native_entered.as_raw_fd(),
            native_release.as_raw_fd(),
            marker.to_string_lossy()
        ),
        false,
    );
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U64);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(706), parked_body(&setter, &provider, word, 706, "down"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    // Release the constructor before the compilation owner can join it on
    // an assertion failure.
    let mut release = ReleaseOnDrop(release_stream);
    let mut input = start_input(inputs, key(706));
    input.budget = Some(execution.policy().budget());
    let activation = machine.prepare_start(input).unwrap();
    let native = super::super::NativeActivation::spawn(
        &execution,
        machine.detach_unentered(activation).unwrap(),
        &execution.native_execution_context().unwrap(),
    )
    .unwrap();
    let first = native.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    assert!(matches!(first.stop, Some(ActivationStop::Dependency(_))));
    let pending = native
        .advance(ResumeRequest {
            expected_program: None,
            input: ResumeInput::Dependency,
        })
        .unwrap();
    let mut byte = [0; 4];
    entered.read_exact(&mut byte).unwrap();
    assert_eq!(u32::from_ne_bytes(byte), 0x3FC0);
    assert!(pending.try_complete().unwrap().is_none());

    // Abandoning the response makes the caller's result unknown; it must not
    // cancel the actual in-flight constructor or release its backing.
    drop(pending);
    execution.policy().cancel();
    let observation = native.observe().unwrap();
    let retirement = native.retire().unwrap();
    assert!(observation.try_complete().unwrap().is_none());
    assert!(retirement.try_complete().unwrap().is_none());
    assert!(!marker.try_exists().unwrap());
    let request = jai_semantic_model::ResolvedLibraryRequest::External(
        jai_semantic_model::LinkerLibraryIdentity::Path(provider.clone()),
    );
    let in_flight = machine
        .native_libraries()
        .store
        .prepare_load(&request)
        .expect_err("the native constructor still owns its original reservation");
    assert!(in_flight.to_string().contains("in progress"), "{in_flight}");
    release.0.write_all(b"R").unwrap();

    let observed = observation.wait().unwrap();
    assert_eq!(std::fs::read(&marker).unwrap(), b"C");
    assert!(matches!(observed.stop, Some(ActivationStop::Failed)));
    assert!(
        observed.fault.unwrap().message.contains("cancel"),
        "the original owner reports cancellation only after native completion"
    );
    assert!(
        retirement.wait().unwrap().is_err(),
        "a terminal activation is not prematurely retired"
    );
    let again = native.observe().unwrap().wait().unwrap();
    assert!(matches!(again.stop, Some(ActivationStop::Failed)));
    assert_eq!(
        std::fs::read(&marker).unwrap(),
        b"C",
        "no constructor replay"
    );
    assert!(matches!(
        machine.native_libraries().store.prepare_load(&request),
        Ok(jai_ffi::LibraryLoadPreparation::Ready(_))
    ));
    execution.finish_callbacks();
}

#[derive(Clone, Copy, Debug)]
enum CallbackFpAction {
    Read,
    Set,
    SetThenFault,
}

fn check_callback_fp_boundary(path: std::path::PathBuf, action: CallbackFpAction) {
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: word,
        typed: false,
    });
    let mut shape = signature(Vec::new(), vec![word]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(711), shape);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let failure = builder.create_block();
    let result = builder
        .add_block_parameter(failure, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_jir::HostEffectRequest::CallForeignByName {
                    binding: foreign_binding(
                        &path,
                        match action {
                            CallbackFpAction::Read => "read_current",
                            CallbackFpAction::Set | CallbackFpAction::SetThenFault => "set_up",
                        },
                        word,
                        711,
                    ),
                },
                arguments: Vec::new(),
                result: Some(result),
                additional_results: Vec::new(),
                resume: failure,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            failure,
            match action {
                CallbackFpAction::SetThenFault => Terminator::Trap {
                    kind: jai_jir::CheckKind::Assert,
                },
                CallbackFpAction::Read | CallbackFpAction::Set => Terminator::Return {
                    values: vec![result],
                },
            },
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(0, 1),
            })),
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(711), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let callback = machine
        .procedure_address(&inputs, &key(711), "callback")
        .unwrap();
    let library = load_test_library(
        &mut machine,
        &jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(path),
        ),
    );
    let invoke = lookup_test_symbol(&mut machine, library, "invoke");
    let signature = jai_ffi::NativeSignature::prepare(
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        "invoke",
        &jai_ffi::NativeSignatureKey {
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![pointer],
            result: Some(word),
            fixed_arguments: None,
            forced_sret: false,
        },
    )
    .unwrap();
    let fp = jai_ffi::NativeEnvironment::ordinary();
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: the C fixture and prepared callback have exact matching ABIs.
            unsafe {
                jai_ffi::call(
                    &signature,
                    invoke,
                    &[jai_ffi::FfiArgument::Scalar(jai_ffi::ScalarValue::pointer(
                        callback,
                    ))],
                    0,
                    &fp,
                )
            }
        })
        .unwrap();
    use super::super::callback::Trap;
    match (action, returned.trap) {
        (CallbackFpAction::SetThenFault, Some(Trap::Fault(fault))) => {
            assert_eq!(fault.message, "assertion failed");
        },
        (CallbackFpAction::SetThenFault, None) => {
            panic!("the callback fault must be retained until the native caller returns");
        },
        (_, Some(Trap::Fault(fault))) => panic!("{action:?} callback fault: {fault:?}"),
        (_, Some(Trap::Exit(code))) => panic!("{action:?} callback exit {code}"),
        (_, Some(Trap::Panic(payload))) => std::panic::resume_unwind(payload),
        (_, None) => {},
    }
    let jai_ffi::FfiValue::Scalar(observed) = returned.value.unwrap() else {
        panic!("the native caller reports the final controls");
    };
    let (controls, result) = match action {
        CallbackFpAction::Read => (DOWN, DOWN),
        CallbackFpAction::Set => (UP, 73),
        CallbackFpAction::SetThenFault => (UP, 0),
    };
    let observed = u64::try_from(observed.integer().unwrap()).unwrap();
    assert_eq!(observed & CONTROL_MASK, controls);
    assert_eq!(observed >> 32, result);
    assert_eq!(registers(fp.snapshot()).0 & CONTROL_MASK, controls);
}

#[test]
fn resident_callback_getter_observes_the_native_callers_environment() {
    with_fp_library(
        &jai_test_support::child_test_path!(
            resident_callback_getter_observes_the_native_callers_environment
        ),
        |path| check_callback_fp_boundary(path, CallbackFpAction::Read),
    );
}

#[test]
fn resident_callback_setter_returns_its_final_environment() {
    with_fp_library(
        &jai_test_support::child_test_path!(resident_callback_setter_returns_its_final_environment),
        |path| check_callback_fp_boundary(path, CallbackFpAction::Set),
    );
}

#[test]
fn resident_callback_fault_preserves_its_performed_native_setter() {
    with_fp_library(
        &jai_test_support::child_test_path!(
            resident_callback_fault_preserves_its_performed_native_setter
        ),
        |path| check_callback_fp_boundary(path, CallbackFpAction::SetThenFault),
    );
}

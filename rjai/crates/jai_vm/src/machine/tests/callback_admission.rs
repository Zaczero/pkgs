use std::sync::mpsc;
use std::time::Duration;

use super::*;

fn store_callback(fixture: &mut Fixture) -> Function {
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: u64_type,
        typed: true,
    });
    let mut shape = signature(vec![pointer], vec![u64_type]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), shape);
    let block = builder.create_block();
    let argument = builder
        .add_block_parameter(block, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let place = builder
        .append_project_dereference(block, argument, u64_type, 8, None)
        .unwrap();
    let value = builder
        .append_constant(block, u64_type, fixture.integer(73), None)
        .unwrap();
    builder.append_store(block, place, value, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn creator_callback_shares_world_and_retains_native_completion() {
    assert_shared_creator_callback(false);
}

#[test]
fn creator_callback_preserves_the_original_trap_and_output() {
    assert_shared_creator_callback(true);
}

#[test]
fn retained_creator_callback_executes_during_another_machines_native_publication() {
    let root = jai_test_support::TestRoot::new("retained-creator-publication");
    let library = super::cold_load::compile_shared(
        &root,
        "retained",
        r#"
#include <stdint.h>
#include <errno.h>
EXPORT uint64_t invoke(uint64_t (*callback)(uint64_t *), uint64_t *witness,
                uint64_t *observation) {
    errno = 41;
    observation[0] = callback(witness);
    observation[1] = errno;
    observation[2] += 1;
    return 91;
}
"#,
        false,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let id = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library),
        ))
        .unwrap();
    let symbol = libraries.symbol(id, "invoke").unwrap();
    type Callback = unsafe extern "C" fn(*mut u64) -> u64;
    type Invoke = unsafe extern "C" fn(Callback, *mut u64, *mut u64) -> u64;
    // SAFETY: invoke is the C fixture export with this signature, and symbol
    // retains the library until after its last call.
    let invoke: Invoke = unsafe { std::mem::transmute(symbol.address().as_u64()) };
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), store_callback(&mut fixture));
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut first = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let address = first
        .procedure_address(&inputs, &key(1), "retained_creator")
        .unwrap();
    // SAFETY: key(1) has this C signature and the compilation execution
    // retains its callback after first is dropped.
    let callback: Callback = unsafe { std::mem::transmute(address) };
    drop(first);
    let mut second = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let mut witness = 19;
    let mut observation = [u64::MAX, u64::MAX, 0];
    let returned = second
        .call_native_function(None, execution.policy().arithmetic(), &[], || {
            // SAFETY: invoke and callback have the fixture's C signatures;
            // witness and the three observation elements remain writable.
            unsafe { invoke(callback, &mut witness, observation.as_mut_ptr()) }
        })
        .unwrap();
    let failures = execution.policy().take_callback_failures();
    eprintln!(
        "live compilation; M1 dropped; M2 native publication: raw={}, observation={observation:?}, witness={witness}, failures={failures:?}",
        returned.value,
    );
    assert_eq!(returned.value, 91);
    assert!(returned.trap.is_none());
    assert_eq!(
        observation,
        [73, 41, 1],
        "Task1020: the retained creator callback must execute"
    );
    assert_eq!(witness, 73);
    assert!(failures.is_empty());
    drop(symbol);
    libraries.unload(id).unwrap();
}

fn assert_shared_creator_callback(original_fault: bool) {
    let root = jai_test_support::TestRoot::new("vm-creator-callback-admission");
    let library = super::cold_load::compile_shared(
        &root,
        "admission",
        r#"
#include <stdint.h>
#include <errno.h>
static uint64_t calls;
EXPORT uint64_t invoke(uint64_t (*callback)(uint64_t *), uint64_t *witness,
                void (*release)(void), uint64_t *observation) {
    errno = 41;
    observation[0] = callback(witness);
    observation[1] = errno;
    observation[2] = ++calls;
    release();
    return 91;
}
"#,
        false,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let id = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library),
        ))
        .unwrap();
    let invoke_symbol = libraries.symbol(id, "invoke").unwrap();
    type Callback = unsafe extern "C" fn(*mut u64) -> u64;
    type Release = unsafe extern "C" fn();
    type Invoke = unsafe extern "C" fn(Callback, *mut u64, Release, *mut u64) -> u64;
    // SAFETY: invoke is the C fixture export with this signature; its symbol
    // guard retains the library throughout the call.
    let invoke: Invoke = unsafe { std::mem::transmute(invoke_symbol.address().as_u64()) };
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), store_callback(&mut fixture));
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: u64_type,
        typed: true,
    });
    let mut registration =
        FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![pointer]));
    let mut callback_shape = signature(vec![pointer], vec![u64_type]);
    callback_shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    registration.register_signature(SignatureId(1), callback_shape);
    let block = registration.create_block();
    let callback = registration
        .append_function_ref(
            block,
            pointer,
            "busy_creator",
            SignatureId(1),
            None,
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(0, 1),
            })),
        )
        .unwrap();
    bodies.calls.insert(
        (key(2), registration.last_instruction().unwrap()),
        DirectCallTarget::Body(key(1)),
    );
    registration
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![callback],
            },
            None,
        )
        .unwrap();
    bodies
        .functions
        .insert(key(2), registration.finish().unwrap());
    bodies.functions.insert(
        key(3),
        callback_output_fault_body(&mut fixture, 3, b"original output"),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let super::super::Outcome::Returned(registered) = machine
        .run(
            Rc::clone(&inputs),
            &key(2),
            &[],
            None,
            execution.policy().arithmetic(),
        )
        .unwrap()
    else {
        panic!("the registration root returns its C procedure value");
    };
    let address = u64::from_ne_bytes(registered.bytes(0).unwrap().try_into().unwrap());
    drop(registered);
    let original = machine
        .procedure_address(&inputs, &key(3), "original_fault")
        .unwrap();
    // SAFETY: key(3) is the C callback with no arguments and an i64 result,
    // retained by this live compilation execution.
    let original: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(original) };
    // SAFETY: the registration body returned key(1), whose C signature is
    // Callback; the execution retains that callback for the following call.
    let callback: Callback = unsafe { std::mem::transmute(address) };
    let (release_tx, release_rx) = mpsc::channel();
    let release_signature = Arc::new(
        jai_ffi::NativeSignature::prepare(
            &fixture.types,
            &fixture.aggregates,
            &fixture.target,
            "release",
            &jai_ffi::NativeSignatureKey {
                calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
                has_context: false,
                arguments: Vec::new(),
                result: None,
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap(),
    );
    let release = jai_ffi::callback(
        release_signature,
        move |_, _fp| {
            release_tx.send(()).unwrap();
            Some(jai_ffi::FfiValue::Unit)
        },
        |_, _fp| panic!("release runs on the creating C caller"),
    )
    .unwrap();
    // SAFETY: release was constructed with the contextless C () -> void
    // signature and its owner stays alive through the native call.
    let release_fn: Release = unsafe { std::mem::transmute(release.address().as_u64()) };
    let shared_world = Arc::clone(&machine.world);
    let world = Arc::downgrade(&shared_world);
    let mut witness = 19;
    let mut observation = [u64::MAX; 3];
    let returned = machine
        .call_native_function(None, execution.policy().arithmetic(), &[], || {
            if original_fault {
                // SAFETY: original is the retained contextless C callback
                // described above and takes no arguments.
                let value = unsafe { original() };
                assert_eq!(value, 0, "the original trap returns ABI zero");
            }
            let (ready_tx, ready_rx) = mpsc::channel();
            let worker = std::thread::spawn(move || {
                let retained_world = shared_world;
                ready_tx.send(()).unwrap();
                let released = release_rx.recv_timeout(Duration::from_secs(5));
                drop(retained_world);
                released.expect("the C caller releases world custody after the callback");
            });
            ready_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("the foreign thread retains the shared world");
            // SAFETY: the fixture export and callbacks have matching C ABIs;
            // witness and observation provide writable storage for the call.
            let value =
                unsafe { invoke(callback, &mut witness, release_fn, observation.as_mut_ptr()) };
            worker.join().unwrap();
            value
        })
        .unwrap();
    assert_eq!(returned.value, 91, "the native raw return is retained");
    if original_fault {
        let Some(super::super::callback::Trap::Fault(fault)) = &returned.trap else {
            panic!("the original callback retains its language fault");
        };
        assert!(fault.trace.iter().any(|site| site.body() == &key(3)));
        assert!(!fault.message.contains("execution world"));
        assert_eq!(returned.output.len(), 1);
        assert!(
            matches!(&returned.output[0].request, jai_comptime_protocol::HostEffectRequest::Output { bytes, .. }
                if bytes == b"original output")
        );
    } else {
        assert!(returned.trap.is_none());
        assert!(returned.output.is_empty());
    }
    assert_eq!(
        observation,
        [if original_fault { 0 } else { 73 }, 41, 1],
        "callback result, incoming errno, and one native effect"
    );
    assert_eq!(witness, if original_fault { 19 } else { 73 });
    let failures = execution.policy().take_callback_failures();
    assert!(
        failures.is_empty(),
        "shared custody is not an admission failure"
    );
    assert!(execution.policy().take_callback_failures().is_empty());
    drop(returned);
    drop(machine);
    assert!(
        world.upgrade().is_some(),
        "compilation registrations keep their world after machine retirement"
    );
    execution.finish_callbacks();
    drop(execution);
    assert!(
        world.upgrade().is_none(),
        "registration retirement releases its world"
    );
    drop(invoke_symbol);
    libraries.unload(id).unwrap();
}

use jai_comptime_protocol::HostEffectRequest;

use super::super::native_resources::tests::{anonymous_mapping, is_mapped};
use super::*;

fn distinguish_callback_output_sources(function: &mut Function) {
    let authored_file = jai_base::FileId(201);
    let runtime_file = jai_base::FileId(202);
    let authored_owner = jai_test_support::standalone_owner(authored_file);
    let runtime_owner = jai_test_support::standalone_owner(runtime_file);
    let authored = jai_test_support::source_context(&authored_owner, "authored.jai", b"authored");
    let runtime = jai_test_support::source_context(&runtime_owner, "runtime.jai", b"runtime!");
    for (index, block) in function.blocks.iter_mut().take(2).enumerate() {
        let range = jai_base::TextRange::new(index, index + 1);
        let authored_span = jai_jir::SourceSpan {
            file: authored_file,
            range,
        };
        block.terminator_metadata_mut().source = Some(authored_span);
        block.terminator_metadata_mut().diagnostic_source =
            Some(authored.materialized_range(range).unwrap().primary);
        block.terminator_metadata_mut().runtime_source =
            Some(jai_base::RuntimeSourceSite::from_span(
                &runtime.materialized_range(range).unwrap().primary,
            ));
    }
}

fn increment_callback(fixture: &mut Fixture) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut shape = signature(vec![s64], vec![s64]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), shape);
    let entry = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let increment = builder
        .append_constant(entry, s64, fixture.integer(7), None)
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            s64,
            argument,
            increment,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn thread_library(
    root: &jai_test_support::TestRoot,
    name: &str,
    source: &str,
) -> std::path::PathBuf {
    std::fs::write(
        root.join("callback_threads.h"),
        include_str!("callback_threads.h"),
    )
    .unwrap();
    cold_load::compile_shared(root, name, source, false)
}

#[test]
fn only_session_budgets_stop_on_callback_failure_and_preserve_the_original_outcome() {
    use crate::machine::{ExecutionTermination, Fault, FaultKind};
    use crate::{CallbackCause, CompilationExecutionPolicy, VmExecutionBudgetError};

    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), increment_callback(&mut fixture));
    let inputs = bodies.execution_inputs(&fixture.image());
    let machine = Machine::new().unwrap();
    let failure = |cause| crate::CallbackFailure {
        callback: inputs.executable_product(&key(1)),
        registration: None,
        trace: Vec::new(),
        cause,
        _world: Arc::clone(&machine.world),
    };
    let raw = CompilationExecutionPolicy::default();
    let plain = raw.budget();
    raw.record_callback_failure(failure(CallbackCause::Exit(23)));
    assert!(!raw.callback_failed());
    plain.record_instruction().unwrap();
    assert_eq!(plain.metrics().instructions, 1);
    assert_eq!(raw.take_callback_failures().len(), 1);

    let policy = CompilationExecutionPolicy::for_session(Default::default());
    let existing = policy.budget();
    policy.record_callback_failure(failure(CallbackCause::Exit(23)));
    let error = existing.record_instruction().unwrap_err();
    assert_eq!(error, VmExecutionBudgetError::CallbackFailed);
    assert!(!policy.is_cancelled());
    let fault = Fault::execution_budget(error);
    assert!(matches!(
        fault.kind,
        FaultKind::Terminated(ExecutionTermination::CallbackFailed)
    ));
    policy.record_callback_failure(failure(CallbackCause::Fault(fault)));
    policy.record_callback_failure(failure(CallbackCause::Fault(Fault::execution_budget(
        VmExecutionBudgetError::Cancelled,
    ))));
    let mut failures = policy.take_callback_failures();
    assert!(matches!(
        failures.pop_front().unwrap().cause,
        CallbackCause::Exit(23)
    ));
    let CallbackCause::Fault(cancelled) = failures.pop_front().unwrap().cause else {
        panic!("expected independent cancellation");
    };
    assert_eq!(
        cancelled.kind,
        FaultKind::Terminated(ExecutionTermination::Cancelled)
    );
    assert!(failures.is_empty());
    assert!(policy.callback_failed());
    policy.cancel();
    for budget in [existing, policy.budget()] {
        assert_eq!(
            budget.record_instruction(),
            Err(VmExecutionBudgetError::CallbackFailed)
        );
    }
}

#[test]
fn c_threads_execute_independent_callback_budgets_without_charging_the_native_job() {
    let root = jai_test_support::TestRoot::new("vm-shared-callbacks");
    let library = thread_library(
        &root,
        "workers",
        r#"
#include "callback_threads.h"
#include <stdint.h>
#include <errno.h>
typedef int64_t (*callback_t)(int64_t);
struct worker { callback_t callback; int64_t input, first, second; int first_error, error; };
static THREAD_RESULT run(void *raw) {
    struct worker *w = raw;
    errno = 41;
    w->first = w->callback(w->input);
    w->first_error = errno;
    w->second = w->callback(w->input + 1);
    w->error = errno;
    return 0;
}
EXPORT int64_t execute(callback_t callback) {
    struct worker a = { .callback=callback, .input=55 };
    struct worker b = { .callback=callback, .input=73 };
    worker_thread first, second;
    if (start_thread(&first, run, &a)) return -1;
    if (start_thread(&second, run, &b)) { join_thread(first); return -2; }
    join_thread(first);
    join_thread(second);
    if (a.first_error != 41 || b.first_error != 41) return -4;
    if (a.error != 41 || b.error != 41) return -3;
    return a.first * 1000000 + a.second * 10000 + b.first * 100 + b.second;
}
"#,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let id = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library),
        ))
        .unwrap();
    let entry = libraries.symbol(id, "execute").unwrap();
    // SAFETY: execute is the fixture's C export, with its callback pointer
    // passed as one ABI word; entry retains the library through the calls.
    let execute: unsafe extern "C" fn(u64) -> i64 =
        unsafe { std::mem::transmute(entry.address().as_u64()) };

    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), increment_callback(&mut fixture));
    let inputs = bodies.execution_inputs(&fixture.image());
    let policy = Arc::new(crate::CompilationExecutionPolicy::new(
        crate::CompileTimeExecutionOptions {
            max_instructions: Some(4),
            deadline: None,
        },
    ));
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::new(crate::CompilationExecution::new(Arc::clone(&policy))),
    )
    .unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "increment")
        .unwrap();
    let native_budget = crate::VmExecutionBudget::with_instruction_limit(0);
    let returned = machine
        .call_native_function(
            Some(&native_budget),
            jai_engine::RuntimeCheckMode::NONFATAL,
            &[],
            || {
                // SAFETY: address is the retained C (i64) -> i64 callback;
                // execute joins both workers before returning.
                unsafe { execute(address) }
            },
        )
        .unwrap();
    assert_eq!(returned.value, 62_638_081);
    assert!(returned.trap.is_none());
    assert_eq!(native_budget.metrics().instructions, 0);
    assert!(policy.take_callback_failures().is_empty());
    // Raw drivers can consume lifecycle observations even for private
    // products. The serial session has no such consumer: don't queue and
    // retain a stack for each completed invocation until compilation ends.
    let execution = &machine.creator_services().unwrap().execution;
    assert!(matches!(
        execution.services().try_next_for(&[]),
        Some(crate::ExecutionProgress::CompilationService(_))
    ));
    {
        let mut session = Machine::for_session(
            jai_module_libraries::ProviderInputs::external_only(),
            Default::default(),
        )
        .unwrap();
        let address = session
            .procedure_address(&inputs, &key(1), "increment")
            .unwrap();
        for _ in 0..4 {
            // SAFETY: the same retained C signature as above, and all workers join.
            assert_eq!(unsafe { execute(address) }, 62_638_081);
        }
        let execution = &session.creator_services().unwrap().execution;
        assert!(execution.services().try_next_for(&[]).is_none());
        assert!(execution.policy().take_callback_failures().is_empty());
    }

    policy.configure(crate::CompileTimeExecutionOptions {
        max_instructions: Some(0),
        deadline: None,
    });
    let returned = machine
        .call_native_function(None, policy.arithmetic(), &[], || {
            // SAFETY: the retained callback and fixture export match their C
            // ABIs, and execute joins its workers before returning.
            unsafe { execute(address) }
        })
        .unwrap();
    assert_eq!(returned.value, 0);
    assert!(
        returned.trap.is_none(),
        "service failures must not become the native job's trap"
    );
    let failures = policy.take_callback_failures();
    assert_eq!(failures.len(), 4);
    for failure in failures {
        assert_eq!(failure.callback.body(), &key(1));
        let crate::CallbackCause::Fault(fault) = failure.cause else {
            panic!("budget fault")
        };
        assert!(
            fault
                .message
                .contains("compile-time execution exceeded the configured instruction limit"),
            "{fault:?}"
        );
    }
    assert!(policy.take_callback_failures().is_empty());

    policy.configure(crate::CompileTimeExecutionOptions {
        max_instructions: None,
        deadline: None,
    });
    policy.cancel();
    let returned = machine
        .call_native_function(None, policy.arithmetic(), &[], || {
            // SAFETY: the retained callback and fixture export match their C
            // ABIs, and execute joins its workers before returning.
            unsafe { execute(address) }
        })
        .unwrap();
    assert_eq!(returned.value, 0);
    assert!(returned.trap.is_none());
    let failures = policy.take_callback_failures();
    assert_eq!(failures.len(), 4);
    for failure in failures {
        let crate::CallbackCause::Fault(fault) = failure.cause else {
            panic!("cancellation fault")
        };
        assert!(
            fault.message.contains("VM execution cancelled"),
            "{fault:?}"
        );
    }
    drop(machine);
    drop(entry);
    libraries.unload(id).unwrap();
}

#[test]
fn callback_writes_to_the_native_errno_slot_remain_observable() {
    let root = jai_test_support::TestRoot::new("vm-callback-errno-slot");
    let path = cold_load::compile_shared(
        &root,
        "errno_slot",
        r#"
#include <errno.h>
#include <stdint.h>
typedef int32_t (*Callback)(int32_t *);
EXPORT int64_t run(Callback callback) {
    errno = 41;
    int32_t incoming = callback(&errno);
    return (int64_t) incoming * 1000 + errno;
}
"#,
        false,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(path),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "run").unwrap();
    type Callback = unsafe extern "C" fn(*mut i32) -> i32;
    // SAFETY: run is the C fixture export with this signature and symbol
    // retains its library through the call.
    let run: unsafe extern "C" fn(Callback) -> i64 =
        unsafe { std::mem::transmute(symbol.address().as_u64()) };
    let mut fixture = Fixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut shape = signature(vec![pointer], vec![s32]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut body = FunctionBuilder::new(SignatureId(1), shape);
    let block = body.create_block();
    let argument = body
        .add_block_parameter(block, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let place = body
        .append_project_dereference(block, argument, s32, 4, None)
        .unwrap();
    let incoming = body.append_load(block, place, None).unwrap();
    let outgoing = body
        .append_constant(block, s32, fixture.integer(79), None)
        .unwrap();
    body.append_store(block, place, outgoing, None).unwrap();
    body.set_terminator(
        block,
        Terminator::Return {
            values: vec![incoming],
        },
        None,
    )
    .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), body.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "errno_slot")
        .unwrap();
    // SAFETY: the generated callback has the declared C pointer signature and
    // remains retained by the machine through the native call.
    let callback: Callback = unsafe { std::mem::transmute(address) };
    // An idle creator callback is refused and must leave errno alone.
    // SAFETY: the same retained callback and fixture remain live here.
    assert_eq!(unsafe { run(callback) }, 41);
    let foreign = std::thread::spawn(move || {
        // SAFETY: the fixture and callback remain live until join.
        unsafe { run(callback) }
    })
    .join()
    .unwrap();
    assert_eq!(foreign, 41079);
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: run and callback match the fixture's C declarations;
            // run passes its live errno slot and returns before it expires.
            unsafe { run(callback) }
        })
        .unwrap();
    assert_eq!(returned.value, 41079);
    assert!(returned.trap.is_none());
    assert!(
        machine
            .execution_policy()
            .take_callback_failures()
            .is_empty()
    );
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn foreign_callback_executes_during_native_thread_local_destructors() {
    let root = jai_test_support::TestRoot::new("vm-native-tls-callback");
    let library = thread_library(
        &root,
        "tls_callback",
        r#"
#include <errno.h>
#include "callback_threads.h"
#include <stdint.h>
#include <stdlib.h>
typedef int64_t (*Callback)(int64_t);
struct State {
    Callback callback;
    uint64_t *observed;
    thread_id owner;
    int error;
};
static thread_key key;
static void THREAD_CALL cleanup(void *opaque) {
    struct State *state = opaque;
    errno = 43;
    state->observed[2] = state->callback(47);
    state->observed[3] = errno;
    state->observed[4] = same_thread(state->owner, current_thread()) != 0;
}
static THREAD_RESULT worker(void *opaque) {
    struct State *state = opaque;
    state->owner = current_thread();
    state->error = set_local(key, state);
    if (state->error) return 0;
    errno = 41;
    state->observed[0] = state->callback(31);
    state->observed[1] = errno;
    return 0;
}
EXPORT uint64_t run(Callback callback, uint64_t *observed) {
    int error = make_key(&key, cleanup);
    if (error) return error;
    struct State state = {.callback = callback, .observed = observed};
    worker_thread thread;
    error = start_thread(&thread, worker, &state);
    if (error) {
        delete_key(key);
        return error;
    }
    join_thread(thread);
    error = delete_key(key);
    return state.error ? state.error : error;
}
"#,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "run").unwrap();
    type Callback = unsafe extern "C" fn(i64) -> i64;
    type Run = unsafe extern "C" fn(Callback, *mut u64) -> u64;
    // SAFETY: run is the C fixture export with this signature and symbol
    // retains the loaded library throughout the invocation.
    let run: Run = unsafe { std::mem::transmute(symbol.address().as_u64()) };
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), increment_callback(&mut fixture));
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "tls_callback")
        .unwrap();
    // SAFETY: increment_callback has this C signature and its trampoline stays
    // live through the joined thread and its thread-local destructor.
    let callback: Callback = unsafe { std::mem::transmute(address) };
    let mut observed = [u64::MAX; 5];
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: both C signatures match and observed supplies five
            // writable u64 slots until run has joined its worker.
            unsafe { run(callback, observed.as_mut_ptr()) }
        })
        .unwrap();
    assert_eq!(
        returned.value, 0,
        "thread setup, join and key retirement complete"
    );
    assert!(returned.trap.is_none());
    let failures = machine.execution_policy().take_callback_failures();
    assert_eq!(observed, [38, 41, 54, 43, 1], "{failures:?}");
    assert!(failures.is_empty(), "{failures:?}");
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn independent_cold_callers_share_the_image_then_the_exact_symbol() {
    run_isolated(
        &jai_test_support::child_test_path!(
            independent_cold_callers_share_the_image_then_the_exact_symbol
        ),
        || {
            use std::time::{Duration, Instant};

            use super::super::decode::ForeignTarget;
            use super::super::foreign::{ForeignSymbolPreparation, NativeOperation};
            let bound = Duration::from_secs(10);
            let mode = jai_engine::RuntimeCheckMode::NONFATAL;
            // Deliberately finish the owner's lookup before the exact first
            // subscriber resumes. A failed symbol must not be resolved twice.
            for name in ["clock_gettime", "jai_missing_clock_for_test"] {
                let mut machine = Machine::new().unwrap();
                let target = ForeignTarget {
                    library: jai_semantic_model::ResolvedLibraryRequest::External(
                        jai_semantic_model::LinkerLibraryIdentity::LogicalName("libc".into()),
                    ),
                    library_declaration: None,
                    symbol: name.into(),
                };
                let ForeignSymbolPreparation::Native(open @ NativeOperation::Load { .. }) =
                    machine.prepare_foreign_symbol(&target, &[]).unwrap()
                else {
                    panic!("the first use owns the load");
                };
                let world = Arc::clone(&machine.world);
                let policy = Arc::clone(machine.execution_policy());
                let (send, receive) = std::sync::mpsc::channel();
                let (release, published) = std::sync::mpsc::channel();
                let worker = std::thread::spawn(move || {
                    let mut other = Machine::from_world(
                        Arc::clone(&world),
                        Rc::new(super::super::local::Execution::new(world.memory.clone())),
                        policy,
                        None,
                        None,
                    );
                    let budget =
                        crate::VmExecutionBudget::with_limits(None, Some(Instant::now() + bound));
                    let subscribe = |machine: &Machine, target: &ForeignTarget| {
                        let ForeignSymbolPreparation::Native(wait @ NativeOperation::Wait { .. }) =
                            machine.prepare_foreign_symbol(target, &[]).unwrap()
                        else {
                            panic!("competing use tried to enter the loader");
                        };
                        wait
                    };
                    let wait = |machine: &mut Machine, op, budget: &crate::VmExecutionBudget| {
                        jai_ffi::set_errno(41);
                        let completion = machine
                            .invoke_native_operation(op, &mut 0, Some(budget), mode, None)
                            .unwrap();
                        assert_eq!(jai_ffi::errno(), 41);
                        machine.complete_native_value(completion.value).map(drop)
                    };
                    let early = subscribe(&other, &target);
                    let distinct = ForeignTarget {
                        symbol: "abs".into(),
                        ..target.clone()
                    };
                    let image_only = subscribe(&other, &distinct);
                    let withdraw = subscribe(&other, &target);
                    let cancelled = crate::VmExecutionBudget::unlimited();
                    cancelled.cancel();
                    assert!(matches!(
                        wait(&mut other, withdraw, &cancelled).unwrap_err().kind,
                        super::super::FaultKind::Terminated(
                            super::super::ExecutionTermination::Cancelled
                        )
                    ));
                    send.send(()).unwrap();
                    wait(&mut other, image_only, &budget).unwrap();
                    let late = subscribe(&other, &target);
                    send.send(()).unwrap();
                    published.recv_timeout(bound).unwrap();
                    for op in [early, late] {
                        let outcome = wait(&mut other, op, &budget);
                        if name == "clock_gettime" {
                            outcome.unwrap();
                            assert!(matches!(
                                other.prepare_foreign_symbol(&target, &[]).unwrap(),
                                ForeignSymbolPreparation::Ready(_)
                            ));
                        } else {
                            assert!(outcome.unwrap_err().message.contains(name));
                        }
                    }
                });
                receive.recv_timeout(bound).unwrap();
                let completion = machine
                    .invoke_native_operation(
                        open,
                        &mut 0,
                        None,
                        mode,
                        Some(&jai_ffi::NativeEnvironment::ordinary()),
                    )
                    .unwrap();
                assert!(completion.trap.is_none());
                receive.recv_timeout(bound).unwrap();
                assert_eq!(
                    machine.complete_native_value(completion.value).is_ok(),
                    name == "clock_gettime"
                );
                release.send(()).unwrap();
                worker.join().unwrap();
                close_test_machine(machine);
            }
        },
    );
}

// The Windows loader serializes DLL initialization with thread startup and exit;
// joining a worker inside DllMain would deadlock.
#[cfg(unix)]
#[test]
fn same_library_constructor_joins_preexisting_callback_worker_without_waiting_on_load() {
    let root = jai_test_support::TestRoot::new("vm-same-library-constructor-worker");
    let bridge = cold_load::compile_shared(
        &root,
        "bridge",
        r#"
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
typedef uint64_t (*Callback)(void);
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static pthread_t worker;
static Callback callback;
static int started, trigger;
static uint64_t result;
static void *run(void *unused) {
    (void)unused;
    pthread_mutex_lock(&mutex);
    started = 1;
    pthread_cond_broadcast(&changed);
    while (!trigger) pthread_cond_wait(&changed, &mutex);
    pthread_mutex_unlock(&mutex);
    result = callback();
    return 0;
}
void start_worker(Callback value) {
    callback = value;
    if (pthread_create(&worker, 0, run, 0)) abort();
    pthread_mutex_lock(&mutex);
    while (!started) pthread_cond_wait(&changed, &mutex);
    pthread_mutex_unlock(&mutex);
}
uint64_t invoke_and_join(void) {
    pthread_mutex_lock(&mutex);
    trigger = 1;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&mutex);
    if (pthread_join(worker, 0)) abort();
    return result;
}
"#,
        false,
    );
    let outer = cold_load::compile_shared(
        &root,
        "outer",
        r#"
#include <stdint.h>
extern uint64_t invoke_and_join(void);
static uint64_t constructors, callback_result;
__attribute__((constructor)) static void initialize(void) {
    ++constructors;
    callback_result = invoke_and_join();
}
uint64_t observation(void) { return constructors * 100 + callback_result; }
uint64_t nested(void) { return 73; }
"#,
        true,
    );

    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let mut callback_shape = signature(Vec::new(), vec![u64_type]);
    callback_shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut callback = FunctionBuilder::new(SignatureId(1), callback_shape);
    callback.set_runtime(false);
    let entry = callback.create_block();
    let call = callback.create_block();
    let returned = callback.create_block();
    let value = callback
        .add_block_parameter(returned, u64_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    callback
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: b"constructor worker prefix\n".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume: call,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    callback
        .set_terminator(
            call,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: HostEffectRequest::CallForeignByName {
                    binding: cold_load::foreign_binding(&outer, "nested", u64_type, 9121),
                },
                arguments: Vec::new(),
                result: Some(value),
                additional_results: Vec::new(),
                resume: returned,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    callback
        .set_terminator(
            returned,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), callback.finish().unwrap());
    bodies.functions.insert(
        key(2),
        cold_load::foreign_call_body(
            2,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            cold_load::foreign_binding(&outer, "observation", u64_type, 9122),
        ),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&key(1));
    let owner = product.service_owner().unwrap();
    let dropped = Arc::new(std::sync::Mutex::new(Vec::new()));
    owner
        .register_owned_native_resource(super::super::NativeResource::Probe(
            super::super::native_resources::DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            },
        ))
        .unwrap();
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "constructor_callback")
        .unwrap();
    let library = load_test_library(
        &mut machine,
        &jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(bridge),
        ),
    );
    let start = lookup_test_symbol(&mut machine, library, "start_worker");
    // SAFETY: the C fixture's setter takes the exact callback ABI, and the
    // worker is joined by the constructor before the library is released.
    let start_worker: unsafe extern "C" fn(u64) =
        unsafe { std::mem::transmute(start.address().as_u64()) };
    // SAFETY: address is the retained C () -> u64 callback; the fixture joins
    // its worker before releasing the library or callback owner.
    unsafe { start_worker(address) };
    let outcome = machine
        .run(
            Rc::clone(&inputs),
            &key(2),
            &[],
            None,
            execution.policy().arithmetic(),
        )
        .unwrap();
    let mut output = execution.policy().take_callback_output();
    let event = output
        .pop_front()
        .expect("the compilation retains the worker's prefix");
    assert!(output.is_empty());
    assert_eq!(event.callback.body(), &key(1));
    assert!(event.output.trace.iter().any(|site| site.body() == &key(1)));
    assert_eq!(event.output.request, HostEffectRequest::Output {
        bytes: b"constructor worker prefix\n".to_vec(),
        error: false,
    });
    let mut provider = crate::LocalEffectProvider::new(crate::OutputPolicy::Allow);
    assert_eq!(
        provider.perform(event.output.request).unwrap(),
        jai_comptime_protocol::HostEffectResult::Output {
            bytes_written: b"constructor worker prefix\n".len() as u64,
        }
    );
    assert!(execution.policy().take_callback_output().is_empty());
    let super::super::Outcome::Returned(result) = outcome else {
        panic!("the outer load and observation finish after callback refusal");
    };
    assert_eq!(
        u64::from_le_bytes(result.bytes(0).unwrap().try_into().unwrap()),
        100,
        "one constructor observes the worker's ABI-zero result"
    );
    let failures = execution.policy().take_callback_failures();
    assert_eq!(failures.len(), 1);
    let crate::CallbackCause::Fault(fault) = &failures[0].cause else {
        panic!("same-library load retains the callback's fault");
    };
    assert!(
        fault
            .message
            .contains("library load is already in progress"),
        "{fault:?}"
    );
    assert!(fault.trace.iter().any(|site| site.body() == &key(1)));
    assert!(execution.policy().take_callback_failures().is_empty());
    assert!(owner.native_resource_lease().is_none());
    assert!(dropped.lock().unwrap().is_empty());
    execution.finish_callbacks();
    assert_eq!(*dropped.lock().unwrap(), [1]);
}

// A new worker cannot enter until DllMain returns.
#[cfg(unix)]
#[test]
fn constructor_pthread_callback_refuses_nested_loader_entry_without_replaying_the_load() {
    let root = jai_test_support::TestRoot::new("vm-pthread-constructor-loader");
    let bridge = cold_load::compile_shared(
        &root,
        "bridge",
        r#"
#include <pthread.h>
#include <stdint.h>
#include <errno.h>
typedef uint64_t (*Callback)(void);
static Callback callback;
static uint64_t result;
static void *worker(void *unused) {
#if defined(__x86_64__)
    uint32_t csr=0x3fc0;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
#endif
    errno = 41;
    result = callback();
#if defined(__x86_64__)
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    if ((csr & ~63u) != 0x3fc0) result = 997;
#endif
    if (errno != 41) result = 999;
    return 0;
}
void set_callback(Callback value) { callback = value; }
uint64_t invoke_worker(void) {
    pthread_t thread;
    if (pthread_create(&thread, 0, worker, 0)) return 998;
    pthread_join(thread, 0);
    return result;
}
"#,
        false,
    );
    let outer = cold_load::compile_shared(
        &root,
        "outer",
        r#"
#include <stdint.h>
extern uint64_t invoke_worker(void);
static uint64_t constructors, result;
__attribute__((constructor)) static void initialize(void) {
#if defined(__x86_64__)
    uint32_t csr=0x5f80;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
#endif
    ++constructors;
    result = invoke_worker();
#if defined(__x86_64__)
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    if ((csr & ~63u) != 0x5f80) result = 996;
#endif
}
uint64_t observation(void) { return constructors * 100 + result; }
"#,
        true,
    );
    let nested = cold_load::compile_shared(
        &root,
        "nested",
        "#include <stdint.h>\nuint64_t nested_value(void) { return 73; }\n",
        false,
    );
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let mut callback_shape = signature(Vec::new(), vec![u64_type]);
    callback_shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(1),
        cold_load::foreign_call_body(
            1,
            callback_shape,
            u64_type,
            cold_load::foreign_binding(&nested, "nested_value", u64_type, 9030),
        ),
    );
    bodies.functions.insert(
        key(2),
        cold_load::foreign_call_body(
            2,
            signature(Vec::new(), vec![u64_type]),
            u64_type,
            cold_load::foreign_binding(&outer, "observation", u64_type, 9031),
        ),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let policy = Arc::clone(machine.execution_policy());
    let address = machine
        .procedure_address(&inputs, &key(1), "pthread_loader_callback")
        .unwrap();
    let bridge_id = load_test_library(
        &mut machine,
        &jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(bridge),
        ),
    );
    let setter = lookup_test_symbol(&mut machine, bridge_id, "set_callback");
    // SAFETY: setter is the fixture's C callback setter, address is the
    // retained matching callback, and the constructor joins its worker.
    unsafe {
        let setter: unsafe extern "C" fn(u64) = std::mem::transmute(setter.address().as_u64());
        setter(address);
    }
    let input = start_input(Rc::clone(&inputs), key(2));
    let activation = machine.prepare_start(input.clone()).unwrap();
    assert!(matches!(
        machine.start(&activation, input, &[]).unwrap(),
        super::super::ActivationStop::Returned
    ));
    let first = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(first.bytes(0).unwrap(), 100u64.to_ne_bytes());
    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    assert_eq!(
        activation.native_fp(&machine).unwrap().unwrap().mxcsr() & !63,
        0x5F80,
        "the parent retains its own final environment, not its worker's"
    );
    let super::super::Outcome::Returned(result) = machine
        .run(
            Rc::clone(&inputs),
            &key(2),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("constructor fixture must return");
    };
    assert_eq!(
        result.bytes(0).unwrap(),
        100u64.to_ne_bytes(),
        "the constructor runs once and its refused callback returns ABI zero"
    );
    let failures = policy.take_callback_failures();
    assert_eq!(failures.len(), 1);
    let crate::CallbackCause::Fault(fault) = &failures[0].cause else {
        panic!("loader admission must retain its fault");
    };
    assert!(fault.message.contains("another thread"), "{fault:?}");
    assert!(
        fault.trace.iter().any(|site| site.body() == &key(1)),
        "{fault:?}"
    );
}

#[test]
fn compilation_retains_callback_after_registering_machine_drops_until_terminal_retirement() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), increment_callback(&mut fixture));
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "retained_increment")
        .unwrap();
    drop(machine);
    let invoke = move || {
        // SAFETY: increment_callback has this C signature and execution
        // retains its published trampoline across machine retirement.
        let callback: unsafe extern "C" fn(i64) -> i64 = unsafe { std::mem::transmute(address) };
        // SAFETY: the retained trampoline accepts this integer argument and
        // remains callable after retirement, returning its ABI zero.
        unsafe { callback(55) }
    };
    assert_eq!(std::thread::spawn(invoke).join().unwrap(), 62);
    assert!(execution.policy().take_callback_failures().is_empty());
    execution.finish_callbacks();
    assert_eq!(std::thread::spawn(invoke).join().unwrap(), 0);
}

#[test]
fn retained_callback_keeps_retired_producer_resources_until_unregister_quiesces() {
    run_isolated(
        &jai_test_support::child_test_path!(
            retained_callback_keeps_retired_producer_resources_until_unregister_quiesces
        ),
        check_retained_producer_resources,
    );
}

fn check_retained_producer_resources() {
    let identity = super::super::ActivationIdentity::fresh();
    let mut fixture = Fixture::new();
    let mut bodies = Bodies {
        activation_identity: Some(identity),
        ..Bodies::default()
    };
    bodies
        .functions
        .insert(key(1), increment_callback(&mut fixture));
    let mut terminal = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), Vec::new()));
    let block = terminal.create_block();
    terminal
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    bodies.functions.insert(key(2), terminal.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&key(1));
    let owner = product.service_owner().expect("producer owns the scope");
    let dropped = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mapping = anonymous_mapping();
    let mapping_address = mapping.base_address().as_ptr() as usize;
    owner
        .register_owned_native_resource(super::super::native_resources::NativeResource::Mapping(
            mapping,
        ))
        .unwrap();
    owner
        .register_owned_native_resource(super::super::native_resources::NativeResource::Probe(
            super::super::native_resources::DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            },
        ))
        .unwrap();

    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "retained_resource_callback")
        .unwrap();
    assert!(matches!(
        machine
            .run(
                Rc::clone(&inputs),
                &key(2),
                &[],
                None,
                execution.policy().arithmetic(),
            )
            .unwrap(),
        super::super::Outcome::Returned(_)
    ));
    assert!(
        owner.native_resource_lease().is_none(),
        "ordinary activations cannot acquire a lease after producer retirement"
    );
    assert!(
        dropped.lock().unwrap().is_empty(),
        "the published callback keeps the producer's whole resource scope alive"
    );
    assert!(
        is_mapped(mapping_address),
        "the mapping remains live while the callback registration owns its lease"
    );

    let result = std::thread::spawn(move || {
        // SAFETY: the retained trampoline has increment_callback's C
        // (i64) -> i64 signature and execution owns it until retirement.
        let callback: unsafe extern "C" fn(i64) -> i64 = unsafe { std::mem::transmute(address) };
        // SAFETY: the retained callback accepts this integer argument.
        unsafe { callback(55) }
    })
    .join()
    .unwrap();
    assert_eq!(
        result, 62,
        "callback entry succeeds after producer retirement"
    );
    assert!(execution.policy().take_callback_failures().is_empty());
    execution.finish_callbacks();
    assert!(
        !is_mapped(mapping_address),
        "unregister quiescence releases the producer mapping"
    );
    assert_eq!(*dropped.lock().unwrap(), [1]);

    let refused = std::thread::spawn(move || {
        // SAFETY: the published C trampoline stays callable as a tombstone
        // after registration retirement and retains its original signature.
        let callback: unsafe extern "C" fn(i64) -> i64 = unsafe { std::mem::transmute(address) };
        // SAFETY: the retired trampoline accepts this argument and refuses
        // entry without accessing the retired execution.
        unsafe { callback(55) }
    })
    .join()
    .unwrap();
    assert_eq!(refused, 0, "the unregistered tombstone refuses late entry");
    assert_eq!(
        *dropped.lock().unwrap(),
        [1],
        "retirement is not resurrected"
    );
}

#[test]
fn retained_mapping_survives_overlapping_callbacks_and_shutdown() {
    run_isolated(
        &jai_test_support::child_test_path!(
            retained_mapping_survives_overlapping_callbacks_and_shutdown
        ),
        check_mapping_shutdown,
    );
}

fn check_mapping_shutdown() {
    let root = jai_test_support::TestRoot::new("vm-callback-mapping-shutdown");
    let library = thread_library(
        &root,
        "mapping_barrier",
        r#"
#include "callback_threads.h"
#include <stdint.h>
static int entered[2], released[2], finished[2];
static _Thread_local int slot;
EXPORT uint64_t block_callback(void) {
    if (slot == 2) return 1;
    lock();
    entered[slot] = 1;
    notify_all();
    while (!released[slot]) wait_changed();
    unlock();
    return 1;
}
EXPORT int wait_for_both(void) {
    lock();
    while ((!entered[0] && !finished[0]) || (!entered[1] && !finished[1]))
        wait_changed();
    int both_entered = entered[0] && entered[1];
    unlock();
    return both_entered;
}
EXPORT void release_slot(int index) {
    lock();
    released[index] = 1;
    notify_all();
    unlock();
}
EXPORT int64_t invoke(uint64_t address, int64_t *value, int index) {
    slot = index;
    int64_t result = ((int64_t (*)(int64_t *)) address)(value);
    if (index < 2) {
        lock();
        finished[index] = 1;
        notify_all();
        unlock();
    }
    return result;
}
"#,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let library_id = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library.clone()),
        ))
        .unwrap();
    let invoke_symbol = libraries.symbol(library_id, "invoke").unwrap();
    let wait_symbol = libraries.symbol(library_id, "wait_for_both").unwrap();
    let release_symbol = libraries.symbol(library_id, "release_slot").unwrap();
    // SAFETY: these functions have the signatures declared in the fixture above,
    // and the loaded symbols retain the library until all worker threads join.
    let invoke: unsafe extern "C" fn(u64, *mut i64, i32) -> i64 =
        unsafe { std::mem::transmute(invoke_symbol.address().as_u64()) };
    // SAFETY: wait_for_both is the fixture's contextless C () -> i32 export;
    // wait_symbol retains the library through the worker joins.
    let wait_for_both: unsafe extern "C" fn() -> i32 =
        unsafe { std::mem::transmute(wait_symbol.address().as_u64()) };
    // SAFETY: release_slot is the fixture's C (i32) -> void export;
    // release_symbol retains the library through the worker joins.
    let release_slot: unsafe extern "C" fn(i32) =
        unsafe { std::mem::transmute(release_symbol.address().as_u64()) };

    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let mut shape = signature(vec![pointer], vec![s64]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), shape);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let call = builder.create_block();
    let after_call = builder.create_block();
    let after_output = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let place = builder
        .append_project_dereference(entry, argument, s64, 8, None)
        .unwrap();
    let initial = builder.append_load(entry, place, None).unwrap();
    let seven = builder
        .append_constant(entry, s64, fixture.integer(7), None)
        .unwrap();
    let before = builder
        .append_binary(
            entry,
            s64,
            initial,
            seven,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder.append_store(entry, place, before, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: b"mapping prefix\n".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume: call,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    let native_result = builder
        .add_block_parameter(after_call, u64_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            call,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: HostEffectRequest::CallForeignByName {
                    binding: cold_load::foreign_binding(&library, "block_callback", u64_type, 9110),
                },
                arguments: Vec::new(),
                result: Some(native_result),
                additional_results: Vec::new(),
                resume: after_call,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    let place = builder
        .append_project_dereference(after_call, argument, s64, 8, None)
        .unwrap();
    let value = builder.append_load(after_call, place, None).unwrap();
    let eleven = builder
        .append_constant(after_call, s64, fixture.integer(11), None)
        .unwrap();
    let result = builder
        .append_binary(
            after_call,
            s64,
            value,
            eleven,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .append_store(after_call, place, result, None)
        .unwrap();
    builder
        .set_terminator(
            after_call,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: b"mapping suffix\n".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume: after_output,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            after_output,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let mut terminal = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), Vec::new()));
    let block = terminal.create_block();
    terminal
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    bodies.functions.insert(key(2), terminal.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&key(1));
    let owner = product.service_owner().unwrap();
    let mapping = anonymous_mapping();
    let pointer = mapping.base_address();
    let address = pointer.as_ptr() as usize;
    // SAFETY: the fresh mapping has room and alignment for these three slots;
    // initialization precedes publication and each worker owns a distinct slot.
    unsafe {
        pointer.as_ptr().cast::<i64>().write(10);
        pointer.as_ptr().cast::<i64>().add(1).write(30);
        pointer.as_ptr().cast::<i64>().add(2).write(50);
    }
    owner
        .register_owned_native_resource(super::super::NativeResource::Mapping(mapping))
        .unwrap();
    let dropped = Arc::new(std::sync::Mutex::new(Vec::new()));
    owner
        .register_owned_native_resource(super::super::NativeResource::Probe(
            super::super::native_resources::DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            },
        ))
        .unwrap();
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let callback = machine
        .procedure_address(&inputs, &key(1), "mapping_callback")
        .unwrap();
    assert!(matches!(
        machine
            .run(
                Rc::clone(&inputs),
                &key(2),
                &[],
                None,
                execution.policy().arithmetic()
            )
            .unwrap(),
        super::super::Outcome::Returned(_)
    ));
    assert!(owner.native_resource_lease().is_none());
    drop(machine);
    let open = std::thread::spawn(move || {
        // SAFETY: the registration retains this distinct aligned mapping slot.
        unsafe { invoke(callback, (address as *mut i64).add(2), 2) }
    })
    .join()
    .unwrap();
    assert_eq!(
        open,
        68,
        "the same foreign entry executes before closure: {:?}",
        execution.policy().take_callback_failures()
    );
    // SAFETY: the worker has joined and no other worker uses this slot.
    unsafe { (address as *mut i64).add(2).write(50) };

    let workers: Vec<_> = (0..2)
        .map(|index| {
            std::thread::spawn(move || {
                // SAFETY: each callback receives its own aligned mapping slot.
                // The registration retains the mapping and the library until join.
                unsafe { invoke(callback, (address as *mut i64).add(index as usize), index) }
            })
        })
        .collect();
    // SAFETY: fixture synchronization functions have no borrowed arguments.
    if unsafe { wait_for_both() } == 0 {
        // Unblock and join the other worker before reporting the original fault.
        // SAFETY: both indices designate the two slots in the live fixture.
        unsafe {
            release_slot(0);
            release_slot(1);
        }
        let results: Vec<_> = workers.into_iter().map(|worker| worker.join()).collect();
        panic!(
            "callback returned before the barrier: {results:?}, failures: {:?}",
            execution.policy().take_callback_failures()
        );
    }
    assert_eq!(execution.policy().active_callbacks(), 2);
    assert!(dropped.lock().unwrap().is_empty());
    // SAFETY: worker zero is at the barrier, and the mutex transition above
    // synchronizes the preceding write.
    assert_eq!(unsafe { (address as *const i64).read() }, 17);
    // SAFETY: zero selects the first live fixture barrier slot.
    unsafe { release_slot(0) };
    let mut workers = workers.into_iter();
    assert_eq!(workers.next().unwrap().join().unwrap(), 28);
    assert_eq!(execution.policy().active_callbacks(), 1);
    assert!(dropped.lock().unwrap().is_empty());
    let policy = Arc::clone(execution.policy());
    let shutdown_policy = Arc::clone(&policy);
    let shutdown = std::thread::spawn(move || shutdown_policy.finish_callbacks());
    policy.wait_for_callbacks_retired();
    let late = std::thread::spawn(move || {
        // SAFETY: slot two is distinct from the blocked callback's slot.
        unsafe { invoke(callback, (address as *mut i64).add(2), 2) }
    })
    .join()
    .unwrap();
    // SAFETY: the late worker has joined and the retained registration keeps
    // the mapping live; the second worker is blocked on a different slot.
    let late_slot = unsafe { (address as *const i64).add(2).read() };
    assert!(dropped.lock().unwrap().is_empty());
    // SAFETY: one selects the second live fixture barrier slot.
    unsafe { release_slot(1) };
    assert_eq!(workers.next().unwrap().join().unwrap(), 48);
    shutdown.join().unwrap();
    assert_eq!(late, 0, "foreign entry is refused after admission closes");
    assert_eq!(late_slot, 50, "refused entry does not touch the mapping");
    assert_eq!(policy.active_callbacks(), 0);
    assert!(policy.take_callback_failures().is_empty());
    let output = policy.take_callback_output();
    let prefixes = output.iter().filter(|item| matches!(
        &item.output.request, HostEffectRequest::Output { bytes, .. } if bytes == b"mapping prefix\n"
    )).count();
    let suffixes = output.iter().filter(|item| matches!(
        &item.output.request, HostEffectRequest::Output { bytes, .. } if bytes == b"mapping suffix\n"
    )).count();
    assert_eq!((output.len(), prefixes, suffixes), (6, 3, 3));
    // SAFETY: both workers have joined and the registration still owns custody.
    assert_eq!(unsafe { (address as *const i64).add(1).read() }, 48);
    execution.finish_callbacks();
    assert!(!is_mapped(address));
    assert_eq!(*dropped.lock().unwrap(), [1]);
    let mut providers = take_test_libraries(&output[0].world);
    drop(output);
    providers.close_all().unwrap();
    drop((invoke_symbol, wait_symbol, release_symbol));
    libraries.unload(library_id).unwrap();
}

#[test]
fn shutdown_drains_an_in_flight_retained_callback_before_releasing_its_scope() {
    let identity = super::super::ActivationIdentity::fresh();
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let s32 = fixture.primitive(PrimitiveType::S32);
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let string = fixture.primitive(PrimitiveType::String);
    let endpoint = format!("jai-vm-drain-{}", std::process::id());
    let name = fixture
        .constants
        .intern(jai_semantic_model::ConstantValue::String(
            endpoint.as_bytes().to_vec(),
        ));
    let mut callback_shape = signature(vec![s32], vec![s64]);
    callback_shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), callback_shape);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    builder
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::Output {
                    bytes: b"before resource refusal\n".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    let name = builder.append_constant(resume, string, name, None).unwrap();
    let extent = builder
        .append_constant(resume, s64, fixture.integer(4176), None)
        .unwrap();
    builder
        .append_execution_resource(
            resume,
            &[u64_type, u64_type],
            jai_jir::ExecutionResourceOp::ChannelOpen { name, extent },
            None,
        )
        .unwrap();
    let result = builder
        .append_constant(resume, s64, fixture.integer(1), None)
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
    let mut bodies = Bodies {
        activation_identity: Some(identity),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let mut terminal = FunctionBuilder::new(SignatureId(3), signature(Vec::new(), Vec::new()));
    let block = terminal.create_block();
    terminal
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    bodies.functions.insert(key(2), terminal.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&key(1));
    let owner = product.service_owner().expect("producer owns the scope");
    let dropped = Arc::new(std::sync::Mutex::new(Vec::new()));
    owner
        .register_owned_native_resource(super::super::native_resources::NativeResource::Probe(
            super::super::native_resources::DropProbe {
                id: 7,
                dropped: Arc::clone(&dropped),
            },
        ))
        .unwrap();

    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "retained_resource_callback")
        .unwrap();
    assert!(matches!(
        machine
            .run(
                Rc::clone(&inputs),
                &key(2),
                &[],
                None,
                execution.policy().arithmetic(),
            )
            .unwrap(),
        super::super::Outcome::Returned(_)
    ));
    let scope_lock = owner.lock_native_resources_for_test();
    let callback = std::thread::spawn(move || {
        // SAFETY: the retained callback has the C (i32) -> i64 signature
        // constructed above and its trampoline survives retirement.
        let callback: unsafe extern "C" fn(i32) -> i64 = unsafe { std::mem::transmute(address) };
        // SAFETY: execution remains owned through this thread's join.
        unsafe { callback(0) }
    });
    execution.policy().wait_for_callback_output();
    assert_eq!(execution.policy().active_callbacks(), 1);
    assert!(dropped.lock().unwrap().is_empty());

    let policy = Arc::clone(execution.policy());
    let shutdown_policy = Arc::clone(&policy);
    let shutdown = std::thread::spawn(move || shutdown_policy.finish_callbacks());
    policy.wait_for_callbacks_retired();
    // SAFETY: the C trampoline remains callable after admission is retired.
    let late_callback: unsafe extern "C" fn(i32) -> i64 = unsafe { std::mem::transmute(address) };
    // SAFETY: the retired callback refuses entry.
    assert_eq!(unsafe { late_callback(-1) }, 0);
    assert!(dropped.lock().unwrap().is_empty());
    let output = policy.take_callback_output();
    assert_eq!(output.len(), 1);
    assert_eq!(
        output[0].output.request,
        jai_comptime_protocol::HostEffectRequest::Output {
            bytes: b"before resource refusal\n".to_vec(),
            error: false,
        }
    );
    drop(scope_lock);

    assert_eq!(callback.join().unwrap(), 1);
    shutdown.join().unwrap();
    assert_eq!(policy.active_callbacks(), 0);
    let failures = policy.take_callback_failures();
    assert!(failures.is_empty(), "{failures:?}");
    assert!(dropped.lock().unwrap().is_empty());
    // The callback admitted a real listener under retained custody. It must
    // exclude another listener until the registration itself is dropped.
    let listen = || super::super::native_resources::tests::open_listener(endpoint.as_bytes());
    assert_eq!(owner.native_resource_count(), 2);
    assert!(!listen());
    execution.finish_callbacks();
    assert!(listen());
    execution.finish_callbacks();
    assert_eq!(*dropped.lock().unwrap(), [7]);
    // SAFETY: the retired trampoline remains callable and rejects admission.
    assert_eq!(unsafe { late_callback(-1) }, 0);
}

#[test]
fn callback_allocation_returns_native_writable_memory_on_creator_and_foreign_threads() {
    let program = jai_base::run_on_compiler_stack(|| {
        super::super::placement_tests::compiler_wait_program(
            r#"#import "Compiler";
#run { compiler_wait_for_message(); jai_runtime_default_allocator_proc(.ALLOCATE, 8, 0, null, null); }"#,
        )
    });
    let (service_key, service) = program.graph().functions().find(|(_, f)| f.instructions.iter().any(|i| matches!(&i.kind,
        jai_jir::InstructionKind::CompileTime(jai_jir::CompileTimeOp::RuntimeService { witness, .. }) if witness.service() == super::super::Host::DefaultAllocator))).expect("checked Preload allocator adapter");
    let allocator = service.signatures[&service.signature].clone();
    let mode_ty = allocator.parameters[0];
    let void_ptr = allocator.returns[0];
    let mut fixture = Fixture {
        stores: program.image().semantic_stores_builder(),
        target: *program.image().target(),
    };
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let pointer_slot = fixture.types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let mut shape = signature(vec![pointer_slot], vec![pointer]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), shape);
    builder.register_signature(SignatureId(2), allocator);
    let block = builder.create_block();
    let slot = builder
        .add_block_parameter(block, pointer_slot, jai_jir::ValueClass::Runtime)
        .unwrap();
    let mode = builder
        .append_constant(
            block,
            mode_ty,
            fixture.integer(jai_runtime_abi::allocator_mode::ALLOCATE),
            None,
        )
        .unwrap();
    let size = builder
        .append_constant(block, s64, fixture.integer(8), None)
        .unwrap();
    let zero = builder
        .append_constant(block, s64, fixture.integer(0), None)
        .unwrap();
    let null = builder
        .append_constant(block, void_ptr, fixture.integer(0), None)
        .unwrap();
    let result = builder
        .append_call(
            block,
            Callee::Direct {
                symbol: jai_runtime_abi::RUNTIME_DEFAULT_ALLOCATOR_PROC_SYMBOL.into(),
                signature: SignatureId(2),
            },
            vec![mode, size, zero, null, null],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let result = builder
        .append_cast(block, pointer, result[0], jai_jir::CastKind::Pointer, None)
        .unwrap();
    let saved = builder
        .append_project_dereference(block, slot, pointer, 8, None)
        .unwrap();
    builder.append_store(block, saved, result, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let body = builder.finish().unwrap();
    let call = body
        .instructions
        .iter()
        .find(|instruction| matches!(instruction.kind, jai_jir::InstructionKind::Call { .. }))
        .unwrap()
        .id;
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(service_key.clone(), service.clone());
    bodies.functions.insert(key(1), body);
    bodies
        .calls
        .insert((key(1), call), DirectCallTarget::Body(service_key.clone()));
    let mut reader = FunctionBuilder::new(SignatureId(3), signature(vec![pointer_slot], vec![s64]));
    let block = reader.create_block();
    let slot = reader
        .add_block_parameter(block, pointer_slot, jai_jir::ValueClass::Runtime)
        .unwrap();
    let saved = reader
        .append_project_dereference(block, slot, pointer, 8, None)
        .unwrap();
    let address = reader.append_load(block, saved, None).unwrap();
    let place = reader
        .append_project_dereference(block, address, s64, 8, None)
        .unwrap();
    let value = reader.append_load(block, place, None).unwrap();
    reader
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(2), reader.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let slot = machine.memory.allocate(8, 8).unwrap().retain(&machine);
    let slot_address = slot.address();
    machine
        .memory
        .write(slot_address, &0u64.to_ne_bytes())
        .unwrap();
    let address = {
        let mut scope = machine.enter_world();
        scope
            .procedure_address(&inputs, &key(1), "allocating_callback")
            .unwrap()
    };
    for foreign_thread in [true, false] {
        let invoke = move || {
            // SAFETY: the retained callback uses the fixture's C pointer ABI,
            // slot_address is live writable storage, and its returned non-null
            // allocation is aligned and writable for one u64 until freed below.
            unsafe {
                let callback: unsafe extern "C" fn(u64) -> *mut u64 = std::mem::transmute(address);
                let pointer = callback(slot_address);
                if !pointer.is_null() {
                    pointer.write(73);
                }
                pointer as u64
            }
        };
        let pointer = if foreign_thread {
            std::thread::spawn(invoke).join().unwrap()
        } else {
            let mut scope = machine.enter_world();
            let returned = scope
                .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], invoke)
                .unwrap();
            assert!(returned.trap.is_none());
            returned.value
        };
        let failures = machine.execution_policy().take_callback_failures();
        assert!(failures.is_empty(), "{failures:?}");
        assert_ne!(pointer, 0);
        let mut scope = machine.enter_world();
        let argument =
            super::super::ExecutionArgument::encoded(slot.clone().into_representation(), &scope);
        let super::super::Outcome::Returned(result) = scope
            .run(
                Rc::clone(&inputs),
                &key(2),
                &[argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("native-written allocation must be readable by JIR");
        };
        assert_eq!(result.bytes(0).unwrap(), 73i64.to_ne_bytes());
        call_default_allocator(
            &mut scope,
            jai_runtime_abi::allocator_mode::FREE,
            0,
            8,
            pointer,
        )
        .unwrap();
    }
}

#[test]
fn foreign_callback_reads_native_userdata_without_a_prior_vm_foreign_call() {
    let mut fixture = Fixture::new();
    let mut body = shared_execution::increment_memory_body(&mut fixture);
    body.signatures
        .get_mut(&body.signature)
        .unwrap()
        .calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), body);
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let address = {
        let mut scope = machine.enter_world();
        scope
            .procedure_address(&inputs, &key(1), "native_userdata")
            .unwrap()
    };
    let (returned, value) = std::thread::spawn(move || {
        let mut value = 55i64;
        // SAFETY: the retained callback has the C (*mut i64) -> i64 ABI and
        // value remains live and exclusively writable throughout the call.
        let returned = unsafe {
            let callback: unsafe extern "C" fn(*mut i64) -> i64 = std::mem::transmute(address);
            callback(&raw mut value)
        };
        (returned, value)
    })
    .join()
    .unwrap();
    assert_eq!((returned, value), (62, 62));
    assert!(
        machine
            .execution_policy()
            .take_callback_failures()
            .is_empty()
    );
}

#[test]
fn foreign_callback_reads_and_writes_the_same_retained_vm_allocation() {
    let mut fixture = Fixture::new();
    let mut body = shared_execution::increment_memory_body(&mut fixture);
    body.signatures
        .get_mut(&body.signature)
        .unwrap()
        .calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), body);
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(8, 8).unwrap().retain(&machine);
    let pointer = allocation.address();
    machine.memory.write(pointer, &55i64.to_ne_bytes()).unwrap();
    let address = machine
        .procedure_address(&inputs, &key(1), "shared_pointer")
        .unwrap();
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            std::thread::spawn(move || {
                // SAFETY: the retained callback accepts the fixture's
                // pointer-sized C ABI argument and returns i64.
                let callback: unsafe extern "C" fn(u64) -> i64 =
                    unsafe { std::mem::transmute(address) };
                // SAFETY: allocation retains this initialized writable word
                // through the worker's join, with no competing accesses.
                unsafe { callback(pointer) }
            })
            .join()
            .unwrap()
        })
        .unwrap();
    assert_eq!(returned.value, 62);
    assert!(returned.trap.is_none());
    assert_eq!(
        machine.memory.bytes(pointer, 8).unwrap(),
        62i64.to_ne_bytes()
    );
    assert!(
        machine
            .execution_policy()
            .take_callback_failures()
            .is_empty()
    );
    drop(allocation);
}

#[test]
fn retained_service_survives_native_job_completion_and_finishes_on_its_entering_thread() {
    run_isolated(
        &jai_test_support::child_test_path!(
            retained_service_survives_native_job_completion_and_finishes_on_its_entering_thread
        ),
        check_retained_service,
    );
}

fn check_retained_service() {
    let root = jai_test_support::TestRoot::new("vm-retained-native-service");
    let library = thread_library(
        &root,
        "retained_service",
        r#"
#include "callback_threads.h"
#include <stdint.h>
#include <errno.h>
typedef uint64_t (*callback_t)(void);
static int entered, released, finished;
static worker_thread worker;
static callback_t saved;
static uint64_t result;
static int error, tls_ok;
static _Thread_local int marker;
EXPORT uint64_t native_block(void) {
    lock();
    entered = 1;
    notify_all();
    while (!released) wait_changed();
    unlock();
    if (marker != 73) return 1000000;
    errno = 79;
    return 99;
}

static THREAD_RESULT run(void *unused) {
    marker = 73;
    errno = 41;
    result = saved();
    error = errno;
    tls_ok = marker == 73;
    lock();
    finished = 1;
    notify_all();
    unlock();
    return 0;
}
EXPORT uint64_t start(callback_t callback) {
    saved = callback;
    if (start_thread(&worker, run, 0)) return 1;
    lock();
    while (!entered && !finished) wait_changed();
    int blocked = entered;
    unlock();
    if (!blocked) {
        // A callback fault before native_block must not strand start().
        join_thread(worker);
        return 2;
    }
    return 83;
}
EXPORT uint64_t finish(void) {
    lock();
    released = 1;
    notify_all();
    unlock();
    join_thread(worker);
    return result + error * 1000 + tls_ok * 100000;
}
"#,
    );
    let mut libraries = jai_ffi::LibraryStore::default();
    let id = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library.clone()),
        ))
        .unwrap();
    let start = libraries.symbol(id, "start").unwrap();
    let finish = libraries.symbol(id, "finish").unwrap();
    // SAFETY: start is the C fixture export accepting one callback ABI word;
    // start retains the library through the invocation.
    let start_fn: unsafe extern "C" fn(u64) -> u64 =
        unsafe { std::mem::transmute(start.address().as_u64()) };
    // SAFETY: finish is the fixture's contextless C () -> u64 export, and its
    // symbol guard is transferred to the completion thread.
    let finish_fn: unsafe extern "C" fn() -> u64 =
        unsafe { std::mem::transmute(finish.address().as_u64()) };
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let mut shape = signature(Vec::new(), vec![u64_type]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(1),
        cold_load::foreign_call_body(
            1,
            shape,
            u64_type,
            cold_load::foreign_binding(&library, "native_block", u64_type, 9021),
        ),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let policy = Arc::clone(machine.execution_policy());
    let world = Arc::downgrade(&machine.world);
    let memory = Arc::downgrade(&machine.memory.retained_domain());
    let address = machine
        .procedure_address(&inputs, &key(1), "retained_service")
        .unwrap();
    machine
        .retain_callback_library(machine.callback_procedure(address).unwrap(), start.lease())
        .unwrap();
    let budget = crate::VmExecutionBudget::with_instruction_limit(0);
    let returned = machine
        .call_native_function(Some(&budget), policy.arithmetic(), &[], || {
            // SAFETY: address is the retained contextless C callback accepted
            // by the fixture, which joins its worker in finish_fn.
            unsafe { start_fn(address) }
        })
        .unwrap();
    assert_eq!(
        returned.value,
        83,
        "worker failed to reach native_block: {:?}",
        policy.take_callback_failures()
    );
    assert!(returned.trap.is_none());
    assert_eq!(budget.metrics().instructions, 0);
    assert_eq!(
        policy.active_callbacks(),
        1,
        "the retained callback owns its admitted claim"
    );
    // The worker is blocked in native_block; no further lookups are needed.
    let mut providers = take_test_libraries(&machine.world);
    drop(machine);
    assert!(
        world.upgrade().is_some() && memory.upgrade().is_some(),
        "the admitted native callback retains its world after its registering machine drops"
    );
    let completion = std::thread::spawn(move || {
        let _custody = finish;
        // SAFETY: _custody retains the library, start has created the fixture
        // worker, and finish releases and joins that worker exactly once.
        unsafe { finish_fn() }
    });
    policy.finish_callbacks();
    assert_eq!(completion.join().unwrap(), 179099);
    assert!(policy.take_callback_failures().is_empty());
    assert_eq!(
        policy.active_callbacks(),
        0,
        "terminal handoff waits for actual callback quiescence"
    );
    let refused = std::thread::spawn(move || {
        // SAFETY: the published contextless C trampoline remains callable
        // after retirement and retains its original signature.
        let callback: unsafe extern "C" fn() -> u64 = unsafe { std::mem::transmute(address) };
        // SAFETY: the retired trampoline takes no arguments and refuses entry.
        unsafe { callback() }
    })
    .join()
    .unwrap();
    assert_eq!(
        refused, 0,
        "terminal compilation handoff closes future service admission"
    );
    assert!(policy.take_callback_failures().is_empty());
    execution.finish_callbacks();
    assert!(
        world.upgrade().is_none() && memory.upgrade().is_none(),
        "native quiescence and registration retirement release the callback's world"
    );
    providers.close_all().unwrap();
    drop(start);
    libraries.unload(id).unwrap();
}

#[test]
fn service_callback_output_stays_off_unrelated_native_returns() {
    for worker in [true, false] {
        let mut fixture = Fixture::new();
        let mut bodies = Bodies::default();
        bodies.functions.insert(
            key(1),
            callback_output_body(&mut fixture, 1, &[b"service output"]),
        );
        let inputs = bodies.execution_inputs(&fixture.image());
        let execution = Rc::new(crate::CompilationExecution::default());
        let mut producer = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let mut other_world = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let policy = execution.policy();
        let address = producer
            .procedure_address(&inputs, &key(1), "output_callback")
            .unwrap();
        // The worker shares the creator's world, but not the publication stack.
        // The other creator-thread call shares the stack, but not the world.
        let caller = if worker {
            &mut producer
        } else {
            &mut other_world
        };
        let returned = caller
            .call_native_function(None, policy.arithmetic(), &[], move || {
                if worker {
                    // SAFETY: the compilation retains the C () -> i64
                    // registration through the worker's join.
                    std::thread::spawn(move || unsafe { invoke_output_callback(address) })
                        .join()
                        .unwrap()
                } else {
                    // SAFETY: the compilation retains the same registration
                    // throughout this callback on the creator thread.
                    unsafe { invoke_output_callback(address) }
                }
            })
            .unwrap();
        assert_eq!(returned.value, 37);
        assert!(returned.trap.is_none());
        assert!(returned.output.is_empty());
        let exact = producer
            .call_native_function(None, policy.arithmetic(), &[], || {
                // SAFETY: the producing world still retains the registration.
                unsafe { invoke_output_callback(address) }
            })
            .unwrap();
        assert_eq!(exact.value, 37);
        assert!(exact.trap.is_none());
        assert_eq!(
            exact.output.len(),
            1,
            "same-world reentry owns only its own output"
        );
        assert_eq!(exact.output[0].trace.last().unwrap().body(), &key(1));
        let output = policy.take_callback_output();
        assert_eq!(output.len(), 1);
        assert!(Arc::ptr_eq(&output[0].world, &producer.world));
        assert_eq!(output[0].callback.body(), &key(1));
        assert!(
            matches!(&output[0].output.request, HostEffectRequest::Output { bytes, .. } if bytes == b"service output")
        );
        assert_eq!(output[0].output.trace.last().unwrap().body(), &key(1));
        assert!(policy.take_callback_failures().is_empty());
    }
}

/// # Safety
/// The address must designate a C () -> i64 registration live through the call.
unsafe fn invoke_output_callback(address: u64) -> i64 {
    // SAFETY: the caller supplies the matching signature and retained entry.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    // SAFETY: the function has the stated C signature and takes no arguments.
    unsafe { callback() }
}

#[test]
fn abandoned_native_run_does_not_consume_service_callback_output_or_failures() {
    let root = jai_test_support::TestRoot::new("vm-unrelated-native-output");
    let library = super::cold_load::compile_shared(
        &root,
        "unrelated",
        "#include <stdint.h>\nEXPORT uint64_t unrelated(void) { return 83; }\n",
        false,
    );
    for panic_on_second in [false, true] {
        let mut fixture = Fixture::new();
        let mut bodies = Bodies::default();
        let mut body =
            callback_output_body(&mut fixture, 1, &[b"accepted prefix", b"failed suffix"]);
        distinguish_callback_output_sources(&mut body);
        bodies.functions.insert(key(1), body);
        let u64_type = fixture.primitive(PrimitiveType::U64);
        let binding = super::cold_load::foreign_binding(&library, "unrelated", u64_type, 301);
        let mut builder =
            FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![u64_type]));
        builder.set_runtime(false);
        let entry = builder.create_block();
        let after_native = builder.create_block();
        let end = builder.create_block();
        let result = builder
            .add_block_parameter(after_native, u64_type, jai_jir::ValueClass::Runtime)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: HostEffectRequest::CallForeignByName { binding },
                    arguments: Vec::new(),
                    result: Some(result),
                    additional_results: Vec::new(),
                    resume: after_native,
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
        builder
            .set_terminator(
                after_native,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: HostEffectRequest::Output {
                        bytes: b"unrelated wait".to_vec(),
                        error: false,
                    },
                    arguments: Vec::new(),
                    result: None,
                    additional_results: Vec::new(),
                    resume: end,
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
        builder
            .set_terminator(
                end,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        bodies.functions.insert(key(2), builder.finish().unwrap());
        let inputs = bodies.execution_inputs(&fixture.image());
        let execution = Rc::new(crate::CompilationExecution::default());
        let mut producer = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let mut unrelated = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let policy = execution.policy();
        let world = Arc::downgrade(&producer.world);
        let unrelated_world = Arc::downgrade(&unrelated.world);
        let address = producer
            .procedure_address(&inputs, &key(1), "output_callback")
            .unwrap();
        // SAFETY: the compilation retains the C () -> i64 registration through join.
        let worker = std::thread::spawn(move || unsafe { invoke_output_callback(address) });
        assert_eq!(worker.join().unwrap(), 37);
        // The callback has returned, so its prefix and suffix are already
        // queued when this unrelated Run crosses its native return boundary.
        let super::super::Outcome::Effect { request, run } = unrelated
            .run(inputs, &key(2), &[], None, policy.arithmetic())
            .unwrap()
        else {
            panic!("the unrelated run should suspend on its own output request");
        };
        unrelated.abandon(run).unwrap();
        assert_eq!(*request, HostEffectRequest::Output {
            bytes: b"unrelated wait".to_vec(),
            error: false
        });
        close_test_machine(unrelated);
        assert!(unrelated_world.upgrade().is_none());
        drop(producer);
        execution.finish_callbacks();
        assert!(
            world.upgrade().is_some(),
            "the pending service output owns its producer world"
        );

        struct Provider {
            panic_on_second: bool,
            attempts: Vec<Vec<u8>>,
            log: jai_comptime_protocol::EffectLog,
        }

        impl jai_comptime_protocol::EffectProvider for Provider {
            fn perform(
                &mut self,
                request: jai_comptime_protocol::HostEffectRequest,
                began: &mut dyn FnMut(),
            ) -> jai_comptime_protocol::HostEffectReply {
                let jai_comptime_protocol::HostEffectRequest::Output { bytes, .. } = request else {
                    panic!("deferred callback produced an output request");
                };
                began();
                self.attempts.push(bytes.clone());
                if bytes == b"failed suffix" {
                    if self.panic_on_second {
                        std::panic::panic_any(String::from("provider panic"));
                    }
                    return Err(jai_comptime_protocol::EffectError::Failed {
                        operation: "callback output".into(),
                        message: "provider refused suffix".into(),
                    });
                }
                Ok(jai_comptime_protocol::HostEffectResult::Output {
                    bytes_written: bytes.len() as u64,
                })
            }

            fn log(&self) -> &jai_comptime_protocol::EffectLog {
                &self.log
            }
        }

        let mut accepted = Vec::new();
        let mut provider = Provider {
            panic_on_second,
            attempts: Vec::new(),
            log: Default::default(),
        };
        for _ in 0..2 {
            policy.perform_callback_output(&mut provider, &mut || {}, &mut |bytes| {
                accepted.extend_from_slice(bytes);
            });
        }
        assert_eq!(provider.attempts, [
            b"accepted prefix".to_vec(),
            b"failed suffix".to_vec()
        ]);
        assert_eq!(accepted, b"accepted prefix");
        let failures = policy.take_callback_failures();
        assert_eq!(failures.len(), 1);
        let failure = &failures[0];
        assert_eq!(failure.callback.body(), &key(1));
        let trace = match &failure.cause {
            crate::CallbackCause::Fault(fault) => &fault.trace,
            crate::CallbackCause::Panic(_) => &failure.trace,
            crate::CallbackCause::Exit(_) => panic!("output provider cannot exit the callback"),
        };
        let source_site = trace
            .iter()
            .rev()
            .find(|site| site.body() == &key(1) && site.diagnostic_source().is_some())
            .expect("retain the callback's bound source facet");
        let diagnostic = source_site.diagnostic_source().unwrap();
        assert_eq!(diagnostic.source().source.id, jai_base::FileId(201));
        assert_eq!(
            diagnostic.source().source.source.as_ref(),
            b"authored",
            "retain the authored preview when runtime provenance differs"
        );
        let crate::machine::FaultSite::Terminator(block) = source_site
            .site()
            .expect("output comes from a callback terminator")
        else {
            panic!("callback output retains its source terminator");
        };
        assert_eq!(
            block,
            jai_jir::BlockId(1),
            "diagnose the failed suffix, not the accepted prefix"
        );
        let runtime = source_site.function().unwrap().blocks[block.0 as usize]
            .terminator_metadata()
            .runtime_source
            .as_ref()
            .unwrap();
        assert_eq!(runtime.anchor().file, jai_base::FileId(202));
        if panic_on_second {
            assert!(
                !failure.trace.is_empty(),
                "retain the deferred callback trace"
            );
            assert!(
                matches!(&failure.cause, crate::CallbackCause::Panic(payload)
                    if payload.downcast_ref::<String>().is_some_and(|message|
                        message == "provider panic")),
                "{:?}",
                failure.cause
            );
        } else {
            let crate::CallbackCause::Fault(fault) = &failure.cause else {
                panic!("provider error remains a callback fault");
            };
            assert!(fault.message.contains("provider refused suffix"));
            assert!(!fault.trace.is_empty());
        }
        assert!(
            world.upgrade().is_some(),
            "the retained failure keeps its callback world alive until consumption"
        );
        drop(failures);
        assert!(world.upgrade().is_none());
    }
}

#[test]
fn retained_foreign_callback_fault_keeps_memory_until_its_outcome_is_consumed() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(1),
        callback_output_fault_body(&mut fixture, 1, b"refused"),
    );
    let s64 = fixture.primitive(PrimitiveType::S64);
    let procedure = fixture.types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![s64],
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut registration =
        FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![procedure]));
    let mut callback_shape = signature(Vec::new(), vec![s64]);
    callback_shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    registration.register_signature(SignatureId(1), callback_shape);
    let block = registration.create_block();
    let callback = registration
        .append_function_ref(
            block,
            procedure,
            "retained_foreign",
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
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let policy = Arc::clone(machine.execution_policy());
    let world = Arc::downgrade(&machine.world);
    let super::super::Outcome::Returned(registered) = machine
        .run(Rc::clone(&inputs), &key(2), &[], None, policy.arithmetic())
        .unwrap()
    else {
        panic!("the registration root returns its C procedure value");
    };
    let address = u64::from_ne_bytes(registered.bytes(0).unwrap().try_into().unwrap());
    drop(registered);
    let value = std::thread::spawn(move || {
        // SAFETY: the registration returned a retained contextless C
        // () -> i64 callback whose trampoline outlives this thread.
        let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
        // SAFETY: the retained callback has the signature above and takes no args.
        unsafe { callback() }
    })
    .join()
    .unwrap();
    assert_eq!(value, 0);
    let output = policy.take_callback_output();
    assert_eq!(
        output.len(),
        1,
        "the fault must preserve its accepted output prefix"
    );
    assert!(
        matches!(&output[0].output.request, HostEffectRequest::Output { bytes, .. } if bytes == b"refused")
    );
    drop(output);
    drop(machine);
    assert!(
        world.upgrade().is_some(),
        "a late failure retains the memory owner after registration retirement"
    );
    let failures = policy.take_callback_failures();
    assert_eq!(failures.len(), 1);
    let failure = &failures[0];
    assert_eq!(failure.callback.body(), &key(1));
    let site = failure
        .registration
        .as_ref()
        .expect("the actual registration source");
    assert_eq!(site.body(), &key(2));
    assert_eq!(
        site.diagnostic_source().unwrap().range(),
        jai_base::TextRange::new(0, 1)
    );
    let crate::CallbackCause::Fault(fault) = &failure.cause else {
        panic!("the executed callback retains its original fault");
    };
    let fault_site = fault
        .trace
        .iter()
        .find(|site| site.body() == &key(1))
        .expect("the original assertion fault retains its executing source");
    assert_eq!(
        fault_site.diagnostic_source().unwrap().range(),
        jai_base::TextRange::new(0, 1)
    );
    assert!(
        policy.take_callback_failures().is_empty(),
        "failure intake drains once"
    );
    assert!(
        world.upgrade().is_some(),
        "the consumed receipt retains custody while being reported"
    );
    drop(failures);
    assert!(
        world.upgrade().is_none(),
        "consuming the last failure must release the retired world"
    );
}

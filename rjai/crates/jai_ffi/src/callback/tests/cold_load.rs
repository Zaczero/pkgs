use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest};
use jai_test_support::TestRoot;

use crate::test_support::{Types, scalar};
use crate::{FfiArgument, FfiValue, LibraryStore, ScalarValue};

fn compile_shared(root: &TestRoot, name: &str, source: &str, bridge_dependency: bool) -> PathBuf {
    let source_path = root.join(format!("{name}.c"));
    let library_path = root.join(format!("lib{name}.so"));
    std::fs::write(&source_path, source).expect("write C cold-load control");
    let output = Command::new(jai_test_support::require_host_tool("cc"))
        .args(["-shared", "-fPIC", "-pthread", "-o"])
        .arg(&library_path)
        .arg(&source_path)
        .args(if bridge_dependency {
            vec![
                "-L",
                root.path().to_str().expect("test path UTF-8"),
                "-Wl,-rpath,$ORIGIN",
                "-lbridge",
            ]
        } else {
            Vec::new()
        })
        .output()
        .expect("spawn C shared-object compiler");
    assert!(
        output.status.success(),
        "C fixture {name} did not compile: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    library_path
}

fn load(store: &mut LibraryStore, path: &Path) -> crate::LibraryId {
    store
        .load_request(&ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::Path(path.to_owned()),
        ))
        .expect("load native control")
}

fn bridge_source() -> &'static str {
    r#"
#define _GNU_SOURCE
#include <stdint.h>
#include <pthread.h>
#include <time.h>
typedef uint64_t (*Callback)(uint64_t);
static Callback callback;
static pthread_mutex_t state_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t state_changed = PTHREAD_COND_INITIALIZER;
static int callback_entered;
static int lookup_started;
void set_callback(Callback value) { callback = value; }
uint64_t invoke_callback(uint64_t value) {
    pthread_mutex_lock(&state_mutex);
    callback_entered = 1;
    pthread_cond_broadcast(&state_changed);
    Callback current = callback;
    pthread_mutex_unlock(&state_mutex);
    return current ? current(value) : UINT64_MAX;
}
void mark_lookup_started(void) {
    pthread_mutex_lock(&state_mutex);
    lookup_started = 1;
    pthread_cond_broadcast(&state_changed);
    pthread_mutex_unlock(&state_mutex);
}
int wait_lookup_started(void) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 3;
    pthread_mutex_lock(&state_mutex);
    while (!lookup_started) {
        int status = pthread_cond_timedwait(&state_changed, &state_mutex, &deadline);
        if (status != 0 && !lookup_started) break;
    }
    int started = lookup_started;
    pthread_mutex_unlock(&state_mutex);
    return started;
}
"#
}

/// Set the callback retained by the native cold-load fixture.
///
/// # Safety
/// `address` must have the fixture's u64-to-u64 callback ABI and remain
/// callable until the fixture no longer invokes it.
unsafe fn set_callback(
    store: &LibraryStore,
    bridge: crate::LibraryId,
    types: &mut Types,
    address: crate::SymbolAddress,
) {
    let symbol = store.symbol(bridge, "set_callback").unwrap();
    let pointer = types.pointer();
    let signature = types.signature(&[pointer], None, None);
    // SAFETY: the fixture setter has one pointer argument and no return value;
    // the caller guarantees the retained callback's ABI and lifetime.
    unsafe {
        crate::call(
            &signature,
            symbol,
            &[FfiArgument::Scalar(ScalarValue::pointer(address.as_u64()))],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
}

/// Call a no-argument u64 function exported by the fixture.
///
/// # Safety
/// The named symbol must implement `extern "C" fn() -> u64` and remain
/// callable for the duration of this invocation.
unsafe fn call_u64(
    store: &LibraryStore,
    library: crate::LibraryId,
    symbol: &str,
    types: &mut Types,
) -> u64 {
    let function = store.symbol(library, symbol).unwrap();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    // SAFETY: the caller guarantees the symbol's ABI and lifetime.
    scalar(
        unsafe {
            crate::call(
                &types.signature(&[], Some(u64), None),
                function,
                &[],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap(),
    )
}

#[test]
fn source_loader_preserves_guest_state_across_constructor_callback_and_resolver() {
    let root = TestRoot::new("ffi-loader-fp");
    let bridge = compile_shared(
        &root,
        "bridge",
        r#"
#include <stdint.h>
typedef uint64_t (*Callback)(uint64_t);
static Callback callback;
static uint64_t destructor_controls;
void set_callback(Callback value) { callback = value; }
uint64_t invoke_callback(uint64_t value) { return callback(value); }
void record_destructor(uint64_t value) { destructor_controls = value; }
uint64_t observed_destructor(void) { return destructor_controls; }
void set_controls(uint64_t value) {
    uint32_t csr = (uint32_t)value;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
}
"#,
        false,
    );
    let provider = compile_shared(
        &root,
        "provider",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(uint64_t);
extern void record_destructor(uint64_t);
static uint64_t constructor_controls, callback_result, resolver_controls;
static uint64_t count;
__attribute__((constructor)) static void initialize(void) {
    uint32_t csr;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    constructor_controls = csr & ~63u;
    ++count;
    callback_result = invoke_callback(constructor_controls);
    csr = 0x5f80;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
}
__attribute__((destructor)) static void finish(void) {
    uint32_t csr;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    record_destructor(csr & ~63u);
    csr = 0x3fc0;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
}
static uint64_t implementation(void) { return 73; }
static void *resolve(void) {
    uint32_t csr;
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    resolver_controls = csr & ~63u;
    return implementation;
}
uint64_t target(void) __attribute__((ifunc("resolve")));
uint64_t observed_constructor(void) { return constructor_controls; }
uint64_t observed_callback(void) { return callback_result; }
uint64_t observed_resolver(void) { return resolver_controls; }
uint64_t constructor_count(void) { return count; }
"#,
        true,
    );
    let mut store = LibraryStore::new();
    let bridge_id = load(&mut store, &bridge);
    let mut types = Types::new();
    let word = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let callback = crate::callback(
        types.signature(&[word], Some(word), None),
        |values, incoming| {
            assert_eq!(incoming.mxcsr() & !63, 0x3FC0);
            Some(values[0].clone())
        },
        |_, _| panic!("constructor runs on the loading thread"),
    )
    .unwrap();
    // SAFETY: the fixture retains this matching callback until after unload.
    unsafe { set_callback(&store, bridge_id, &mut types, callback.address()) };
    let fp = crate::NativeEnvironment::ordinary();
    let setter = store.symbol(bridge_id, "set_controls").unwrap();
    // SAFETY: the fixture setter has one integer argument and returns normally.
    unsafe {
        crate::call(
            &types.signature(&[word], None, None),
            setter,
            &[0x3FC0u64.into()],
            0,
            &fp,
        )
    }
    .unwrap();
    let request = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(provider));
    let crate::LibraryLoadPreparation::Open(load) = store.prepare_load(&request).unwrap() else {
        panic!("the provider must be cold");
    };
    let completion = load.perform(crate::NativeLoaderAdmission::Ordinary, &fp);
    let id = store.complete_load(completion).unwrap().unwrap();
    assert_eq!(fp.snapshot().mxcsr() & !63, 0x5F80);
    let missing = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(
        root.join("missing-provider.so"),
    ));
    let crate::LibraryLoadPreparation::Open(missing_load) = store.prepare_load(&missing).unwrap()
    else {
        panic!("the missing provider must be attempted");
    };
    let failure = store
        .complete_load(missing_load.perform(crate::NativeLoaderAdmission::Ordinary, &fp))
        .unwrap()
        .expect_err("the missing provider must report its native loader error");
    assert!(failure.to_string().contains("missing-provider.so"));
    assert_eq!(fp.snapshot().mxcsr() & !63, 0x5F80);
    let cancelled = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(
        root.join("cancelled-provider.so"),
    ));
    let crate::LibraryLoadPreparation::Open(cancelled_load) =
        store.prepare_load(&cancelled).unwrap()
    else {
        panic!("the cancelled provider must be newly reserved");
    };
    store.cancel_load(cancelled_load).unwrap();
    assert_eq!(fp.snapshot().mxcsr() & !63, 0x5F80);
    let lookup = store.prepare_symbol(id, "target").unwrap();
    let target = lookup
        .perform(crate::NativeLoaderAdmission::Ordinary, &fp)
        .unwrap();
    assert_eq!(fp.snapshot().mxcsr() & !63, 0x5F80);
    for (name, expected) in [
        ("observed_constructor", 0x3FC0),
        ("observed_callback", 0x3FC0),
        ("observed_resolver", 0x5F80),
        ("constructor_count", 1),
    ] {
        // SAFETY: each named fixture function has the no-argument u64 ABI.
        let observed = unsafe { call_u64(&store, id, name, &mut types) };
        assert_eq!(observed, expected, "{name}");
    }
    assert!(matches!(
        store.prepare_load(&request).unwrap(),
        crate::LibraryLoadPreparation::Ready(_)
    ));
    // SAFETY: the fixture exports this no-argument u64 function until unload.
    let observed = unsafe { call_u64(&store, id, "constructor_count", &mut types) };
    assert_eq!(observed, 1);
    drop(target);
    store.unload(id).unwrap();
    // SAFETY: the bridge remains loaded through the destructor observation.
    let observed = unsafe { call_u64(&store, bridge_id, "observed_destructor", &mut types) };
    assert_eq!(observed, 0x1F80);
    drop(callback);
    store.unload(bridge_id).unwrap();
}

#[test]
fn constructor_callback_failure_returns_zero_and_preserves_its_final_state() {
    let root = TestRoot::new("ffi-loader-fp-fault");
    let bridge_path = compile_shared(
        &root,
        "bridge",
        r#"
#include <stdint.h>
typedef uint64_t (*Callback)(uint64_t);
static Callback callback;
void set_callback(Callback value) { callback = value; }
uint64_t invoke_callback(uint64_t value) { return callback(value); }
void set_controls(uint64_t value) {
    uint32_t csr = (uint32_t)value;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
}
"#,
        false,
    );
    let provider = compile_shared(
        &root,
        "provider",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(uint64_t);
static uint64_t result, controls;
__attribute__((constructor)) static void initialize(void) {
    uint32_t csr = 0x3fc0;
    __asm__ volatile("ldmxcsr %0" : : "m"(csr) : "memory");
    result = invoke_callback(41);
    __asm__ volatile("stmxcsr %0" : "=m"(csr));
    controls = csr & ~63u;
}
uint64_t observed_result(void) { return result; }
uint64_t observed_controls(void) { return controls; }
"#,
        true,
    );
    let mut store = LibraryStore::new();
    let bridge_id = load(&mut store, &bridge_path);
    let mut types = Types::new();
    let word = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let setter_signature = types.signature(&[word], None, None);
    let setter = store.symbol(bridge_id, "set_controls").unwrap();
    let registration = crate::callback(
        types.signature(&[word], Some(word), None),
        move |_, incoming| {
            assert_eq!(incoming.mxcsr() & !63, 0x3FC0);
            let nested = crate::NativeEnvironment::from_snapshot(*incoming);
            // SAFETY: the retained fixture setter has the matching native ABI.
            unsafe {
                crate::call(
                    &setter_signature,
                    setter.clone(),
                    &[0x5F80u64.into()],
                    0,
                    &nested,
                )
            }
            .unwrap();
            *incoming = nested.snapshot();
            panic!("callback fault after changing guest controls");
        },
        |_, _| panic!("constructor runs on the entering thread"),
    )
    .unwrap();
    // SAFETY: the provider calls this retained callback with its declared ABI.
    unsafe { set_callback(&store, bridge_id, &mut types, registration.address()) };
    let fp = crate::NativeEnvironment::ordinary();
    let request = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(provider));
    let crate::LibraryLoadPreparation::Open(load) = store.prepare_load(&request).unwrap() else {
        panic!("the provider must be cold");
    };
    let id = store
        .complete_load(load.perform(crate::NativeLoaderAdmission::Ordinary, &fp))
        .unwrap()
        .unwrap();
    // SAFETY: both fixture exports have the no-argument u64 ABI.
    unsafe {
        assert_eq!(call_u64(&store, id, "observed_result", &mut types), 0);
        assert_eq!(
            call_u64(&store, id, "observed_controls", &mut types),
            0x5F80
        );
    }
    assert_eq!(fp.snapshot().mxcsr() & !63, 0x5F80);
    store.unload(id).unwrap();
    drop(registration);
    store.unload(bridge_id).unwrap();
}

fn call_i32(
    store: &LibraryStore,
    library: crate::LibraryId,
    symbol: &str,
    types: &mut Types,
) -> i32 {
    let function = store.symbol(library, symbol).unwrap();
    let s32 = types.primitive(jai_semantic_model::PrimitiveType::S32);
    // SAFETY: the selected fixture functions have the no-argument C s32 ABI.
    scalar(
        unsafe {
            crate::call(
                &types.signature(&[], Some(s32), None),
                function,
                &[],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap(),
    )
}

#[test]
fn constructor_reentry_performs_a_nested_cold_lookup_on_the_origin_thread() {
    let root = TestRoot::new("ffi-cold-constructor-reentry");
    let bridge_path = compile_shared(&root, "bridge", bridge_source(), false);
    let nested_path = compile_shared(
        &root,
        "nested",
        "#include <stdint.h>\nuint64_t nested_lookup(void) { return 73; }\n",
        false,
    );
    let outer_path = compile_shared(
        &root,
        "outer",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(uint64_t);
static uint64_t result;
__attribute__((constructor)) static void call_callback(void) {
    result = invoke_callback(41);
}
uint64_t constructor_result(void) { return result; }
"#,
        true,
    );

    let mut types = Types::new();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let callback_signature = types.signature(&[u64], Some(u64), None);
    let nested_signature = types.signature(&[], Some(u64), None);
    let nested_lookup = Arc::clone(&nested_signature);
    let nested_path_for_callback = nested_path.clone();
    let nested_result = Arc::new(AtomicU64::new(0));
    let callback_nested_result = Arc::clone(&nested_result);
    let registration = crate::callback(
        callback_signature,
        move |arguments, _fp| {
            let mut nested_store = LibraryStore::new();
            let nested_library = load(&mut nested_store, &nested_path_for_callback);
            let symbol = nested_store
                .symbol(nested_library, "nested_lookup")
                .unwrap();
            // SAFETY: nested_lookup is a no-argument C u64 function.
            let result = unsafe {
                crate::call(
                    &nested_lookup,
                    symbol,
                    &[],
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap();
            let result = scalar::<u64>(result);
            callback_nested_result.store(result, Ordering::Release);
            nested_store.unload(nested_library).unwrap();
            let [FfiValue::Scalar(argument)] = arguments else {
                panic!("constructor callback has one scalar argument");
            };
            Some((argument.get::<u64>().unwrap() + result).into())
        },
        |_, _fp| panic!("same-thread constructor callback used the foreign-thread route"),
    )
    .unwrap();

    let mut store = LibraryStore::new();
    let bridge = load(&mut store, &bridge_path);
    // SAFETY: registration retains the matching callback until the fixture closes.
    unsafe { set_callback(&store, bridge, &mut types, registration.address()) };
    let outer = load(&mut store, &outer_path);
    assert_eq!(nested_result.load(Ordering::Acquire), 73);
    assert_eq!(
        // SAFETY: the loaded fixture exports constructor_result as () -> u64.
        unsafe { call_u64(&store, outer, "constructor_result", &mut types) },
        114
    );
}

#[test]
fn same_library_constructor_reentry_is_refused_before_nested_publication() {
    let root = TestRoot::new("ffi-same-library-constructor-reentry");
    let bridge_path = compile_shared(&root, "bridge", bridge_source(), false);
    let outer_path = compile_shared(
        &root,
        "outer",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(uint64_t);
static uint64_t constructor_result;
__attribute__((constructor)) static void call_callback(void) {
    constructor_result = invoke_callback(41);
}
uint64_t outer_value(void) { return constructor_result; }
"#,
        true,
    );

    let mut types = Types::new();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let nested_path = outer_path.clone();
    let nested_published = Arc::new(AtomicBool::new(false));
    let nested_published_by_callback = Arc::clone(&nested_published);
    let refusal = Arc::new(std::sync::Mutex::new(None));
    let refusal_by_callback = Arc::clone(&refusal);
    let registration = crate::callback(
        types.signature(&[u64], Some(u64), None),
        move |_, _fp| {
            let mut nested_store = LibraryStore::new();
            match nested_store.load_request(&ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::Path(nested_path.clone()),
            )) {
                Ok(nested) => {
                    nested_published_by_callback
                        .store(nested_store.identity(nested).is_some(), Ordering::Release);
                    Some(73u64.into())
                },
                Err(error) => {
                    *refusal_by_callback.lock().unwrap() = Some(error.to_string());
                    Some(0u64.into())
                },
            }
        },
        |_, _fp| panic!("same-thread constructor callback used the foreign-thread route"),
    )
    .unwrap();

    let mut store = LibraryStore::new();
    let bridge = load(&mut store, &bridge_path);
    // SAFETY: registration retains the matching callback until the fixture closes.
    unsafe { set_callback(&store, bridge, &mut types, registration.address()) };
    let outer = load(&mut store, &outer_path);
    let refusal = refusal.lock().unwrap().clone();
    assert!(
        refusal
            .as_deref()
            .is_some_and(|message| message.contains("in progress")),
        "same-library recursive load should be refused, got {refusal:?}"
    );
    assert!(
        !nested_published.load(Ordering::Acquire),
        "an in-progress library must not be published by a nested store"
    );
    assert!(store.identity(outer).is_some());
}

#[test]
fn recursive_symbol_resolver_is_refused_without_replaying_its_returned_address() {
    let root = TestRoot::new("ffi-recursive-symbol-resolver");
    let bridge_path = compile_shared(&root, "bridge", bridge_source(), false);
    let provider_path = compile_shared(
        &root,
        "resolver",
        r#"
#include <stdint.h>
extern uint64_t invoke_callback(uint64_t);
static uint64_t resolutions;
static uint64_t implementation(void) { return 81; }
typedef uint64_t (*Function)(void);
static Function resolve_value(void) {
    ++resolutions;
    (void)invoke_callback(41);
    return implementation;
}
uint64_t dynamic_value(void) __attribute__((ifunc("resolve_value")));
uint64_t resolver_count(void) { return resolutions; }
"#,
        true,
    );
    let mut store = LibraryStore::new();
    let bridge = load(&mut store, &bridge_path);
    let provider = load(&mut store, &provider_path);
    let nested = std::rc::Rc::new(std::cell::RefCell::new(Some(
        store.prepare_symbol(provider, "dynamic_value").unwrap(),
    )));
    let nested_lookup = std::rc::Rc::clone(&nested);
    let refusal = std::rc::Rc::new(std::cell::RefCell::new(None));
    let callback_refusal = std::rc::Rc::clone(&refusal);
    let mut types = Types::new();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let registration = crate::callback(
        types.signature(&[u64], Some(u64), None),
        move |arguments, _fp| {
            assert_eq!(arguments, [41u64.into()]);
            let lookup = nested_lookup
                .borrow_mut()
                .take()
                .expect("the native resolver executes only once");
            let error = lookup
                .perform(
                    crate::NativeLoaderAdmission::Callback,
                    &crate::NativeEnvironment::ordinary(),
                )
                .expect_err("a native resolver cannot recursively resolve its own symbol");
            *callback_refusal.borrow_mut() = Some(error.to_string());
            Some(0u64.into())
        },
        |_, _fp| panic!("the resolver stays on its original pthread"),
    )
    .unwrap();
    // SAFETY: registration retains the matching callback until the fixture closes.
    unsafe { set_callback(&store, bridge, &mut types, registration.address()) };
    let symbol = store.symbol(provider, "dynamic_value").unwrap();
    let error = refusal
        .borrow()
        .clone()
        .expect("recursive lookup was refused");
    assert!(
        error.contains("symbol lookup is already in progress"),
        "{error}"
    );
    // SAFETY: the IFUNC resolver returned the provider's C () -> u64 implementation.
    let result = unsafe {
        crate::call(
            &types.signature(&[], Some(u64), None),
            symbol,
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 81);
    assert_eq!(
        // SAFETY: the loaded fixture exports resolver_count as () -> u64.
        unsafe { call_u64(&store, provider, "resolver_count", &mut types) },
        1
    );
    assert!(nested.borrow().is_none());
    assert!(matches!(
        registration.unregister(),
        crate::CallbackRetirement::Quiescent
    ));
    store.unload(provider).unwrap();
    store.unload(bridge).unwrap();
}

#[test]
fn worker_constructor_cold_lookup_exposes_the_native_loader_lock_cycle() {
    let root = TestRoot::new("ffi-worker-constructor-loader-lock");
    let bridge_path = compile_shared(&root, "bridge", bridge_source(), false);
    let nested_path = compile_shared(
        &root,
        "nested",
        "#include <stdint.h>\nuint64_t nested_lookup(void) { return 73; }\n",
        false,
    );
    let outer_path = compile_shared(
        &root,
        "outer",
        r#"
#define _GNU_SOURCE
#include <stdint.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>
extern uint64_t invoke_callback(uint64_t);
extern int wait_lookup_started(void);
static pthread_mutex_t state_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t state_changed = PTHREAD_COND_INITIALIZER;
static pthread_t worker;
static int done;
static int timed_out;
static uint64_t result;
static void *run_callback(void *unused) {
    (void) unused;
    uint64_t value = invoke_callback(41);
    pthread_mutex_lock(&state_mutex);
    result = value;
    done = 1;
    pthread_cond_broadcast(&state_changed);
    pthread_mutex_unlock(&state_mutex);
    return 0;
}
__attribute__((constructor)) static void start_worker(void) {
    if (pthread_create(&worker, 0, run_callback, 0)) return;
    if (!wait_lookup_started()) return;
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_nsec += 250000000;
    if (deadline.tv_nsec >= 1000000000) { deadline.tv_sec += 1; deadline.tv_nsec -= 1000000000; }
    pthread_mutex_lock(&state_mutex);
    while (!done) {
        int status = pthread_cond_timedwait(&state_changed, &state_mutex, &deadline);
        if (status == ETIMEDOUT) break;
    }
    timed_out = !done;
    pthread_mutex_unlock(&state_mutex);
}
int join_worker(void) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 3;
    return pthread_timedjoin_np(worker, 0, &deadline);
}
int constructor_timed_out(void) { return timed_out; }
uint64_t worker_result(void) { return result; }
"#,
        true,
    );

    let mut types = Types::new();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let callback_signature = types.signature(&[u64], Some(u64), None);
    let nested_signature = types.signature(&[], Some(u64), None);
    let nested_lookup = Arc::clone(&nested_signature);
    let mark_signature = types.signature(&[], None, None);
    let nested_load_finished = Arc::new(AtomicBool::new(false));
    let callback_nested_load_finished = Arc::clone(&nested_load_finished);
    let nested_path_for_callback = nested_path.clone();
    let mut route_store = LibraryStore::new();
    let bridge = load(&mut route_store, &bridge_path);
    let mark_symbol = route_store.symbol(bridge, "mark_lookup_started").unwrap();
    let registration = crate::callback(
        callback_signature,
        |_, _fp| Some(99u64.into()),
        move |_, _fp| {
            // The constructor waits for this signal before observing the
            // worker's load attempt. Its dlopen is blocked by glibc until the
            // constructor returns and releases the loader lock.
            // SAFETY: mark_lookup_started has no parameters or result.
            unsafe {
                crate::call(
                    &mark_signature,
                    mark_symbol.clone(),
                    &[],
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap();
            let mut nested_store = LibraryStore::new();
            let nested_library = load(&mut nested_store, &nested_path_for_callback);
            let symbol = nested_store
                .symbol(nested_library, "nested_lookup")
                .unwrap();
            // SAFETY: nested_lookup is a no-argument C u64 function.
            let result = unsafe {
                crate::call(
                    &nested_lookup,
                    symbol,
                    &[],
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap();
            assert_eq!(scalar::<u64>(result), 73);
            callback_nested_load_finished.store(true, Ordering::Release);
            None
        },
    )
    .unwrap();
    // SAFETY: registration retains the matching callback until the worker is joined.
    unsafe { set_callback(&route_store, bridge, &mut types, registration.address()) };

    let outer = load(&mut route_store, &outer_path);
    let joined = route_store.symbol(outer, "join_worker").unwrap();
    let s32 = types.primitive(jai_semantic_model::PrimitiveType::S32);
    // SAFETY: the fixture exports join_worker with the prepared no-argument
    // integer signature, and the loaded library is retained through return.
    let status = unsafe {
        crate::call(
            &types.signature(&[], Some(s32), None),
            joined,
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        scalar::<i32>(status),
        0,
        "worker finishes after dlopen releases the loader lock"
    );
    assert!(nested_load_finished.load(Ordering::Acquire));
    assert_eq!(
        call_i32(&route_store, outer, "constructor_timed_out", &mut types),
        1
    );
    assert_eq!(
        // SAFETY: the loaded fixture exports worker_result as () -> u64.
        unsafe { call_u64(&route_store, outer, "worker_result", &mut types) },
        0
    );
}

#[test]
fn callback_loader_reservation_refuses_another_thread_before_native_entry() {
    let root = TestRoot::new("ffi-callback-loader-reservation");
    let marker = root.join("ordinary-constructor");
    let bridge_path = compile_shared(&root, "bridge", bridge_source(), false);
    let callback_path = compile_shared(
        &root,
        "callback_provider",
        "#include <stdint.h>\n\
         extern uint64_t invoke_callback(uint64_t);\n\
         __attribute__((constructor)) static void initialize(void) {\n\
           uint32_t csr=0x3fc0; __asm__ volatile(\"ldmxcsr %0\" : : \"m\"(csr) : \"memory\");\n\
           (void)invoke_callback(41);\n\
           csr=0x5f80; __asm__ volatile(\"ldmxcsr %0\" : : \"m\"(csr) : \"memory\");\n\
         }\n",
        true,
    );
    let ordinary_path = compile_shared(
        &root,
        "ordinary",
        &format!(
            r#"
#include <stdint.h>
#include <fcntl.h>
#include <unistd.h>
__attribute__((constructor)) static void initialize(void) {{
    int fd=open({:?},O_CREAT|O_WRONLY|O_TRUNC,0600);
    if(fd>=0) {{ (void)write(fd,"O",1); close(fd); }}
}}
uint64_t ordinary_value(void) {{ return 37; }}
"#,
            marker.to_string_lossy()
        ),
        false,
    );
    let gate = Arc::new(super::CallbackGate::new());
    let callback_gate = Arc::clone(&gate);
    let mut types = Types::new();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let registration = crate::callback(
        types.signature(&[u64], Some(u64), None),
        |_, _fp| Some(99u64.into()),
        move |arguments, fp| {
            assert_eq!(arguments, [41u64.into()]);
            assert_eq!(fp.mxcsr() & !63, 0x3FC0);
            callback_gate.enter_and_wait();
            Some(0u64.into())
        },
    )
    .unwrap();
    let mut store = LibraryStore::new();
    let bridge = load(&mut store, &bridge_path);
    // SAFETY: registration retains the matching callback until the fixture closes.
    unsafe { set_callback(&store, bridge, &mut types, registration.address()) };
    let crate::LibraryLoadPreparation::Open(callback_load) = store
        .prepare_load(&ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::Path(callback_path.clone()),
        ))
        .unwrap()
    else {
        panic!("the callback's provider is cold");
    };
    let worker = std::thread::spawn(move || {
        let fp = crate::NativeEnvironment::ordinary();
        let completion = callback_load.perform(crate::NativeLoaderAdmission::Callback, &fp);
        (completion, fp.snapshot())
    });
    if !gate.wait_for_entry() {
        gate.release();
        if let Ok(library) = store.complete_load(worker.join().unwrap().0).unwrap() {
            store.unload(library).unwrap();
        }
        panic!("the native callback constructor did not enter its gate");
    }
    assert!(
        store
            .prepare_load(&ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::Path(callback_path,)
            ))
            .is_err(),
        "the in-flight load retains its original reservation"
    );
    let crate::LibraryLoadPreparation::Open(ordinary_load) = store
        .prepare_load(&ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::Path(ordinary_path.clone()),
        ))
        .unwrap()
    else {
        panic!("the independent provider is cold");
    };
    let refused = ordinary_load.perform(
        crate::NativeLoaderAdmission::Ordinary,
        &crate::NativeEnvironment::ordinary(),
    );
    gate.release();
    let (completion, final_fp) = worker.join().unwrap();
    assert_eq!(final_fp.mxcsr() & !63, 0x5F80);
    let callback_library = store.complete_load(completion).unwrap().unwrap();
    let error = store
        .complete_load(refused)
        .unwrap()
        .expect_err("an ordinary entrant cannot race an admitted callback for the loader lock");
    assert!(
        error.to_string().contains("callback on another thread"),
        "{error}"
    );
    assert!(
        !gate.timed_out(),
        "ordinary admission waited for the native constructor"
    );
    assert!(
        !marker.exists(),
        "the refused ordinary constructor executed"
    );
    let ordinary = load(&mut store, &ordinary_path);
    assert_eq!(
        // SAFETY: the loaded fixture exports ordinary_value as () -> u64.
        unsafe { call_u64(&store, ordinary, "ordinary_value", &mut types) },
        37
    );
    assert_eq!(std::fs::read(&marker).unwrap(), b"O");
    assert!(matches!(
        registration.unregister(),
        crate::CallbackRetirement::Quiescent
    ));
    store.unload(ordinary).unwrap();
    store.unload(callback_library).unwrap();
    store.unload(bridge).unwrap();
}

#[test]
fn worker_constructor_callback_loader_admission_refuses_before_native_wait() {
    let root = TestRoot::new("ffi-worker-constructor-loader-admission");
    let marker = root.join("nested-constructor");
    let bridge_path = compile_shared(&root, "bridge", bridge_source(), false);
    let nested_path = compile_shared(
        &root,
        "nested",
        &format!(
            r#"
#include <stdint.h>
#include <fcntl.h>
#include <unistd.h>
__attribute__((constructor)) static void initialize(void) {{
    int fd=open({:?},O_CREAT|O_WRONLY|O_TRUNC,0600);
    if(fd>=0) {{ (void)write(fd,"N",1); close(fd); }}
}}
uint64_t nested_lookup(void) {{ return 73; }}
"#,
            marker.to_string_lossy()
        ),
        false,
    );
    let outer_path = compile_shared(
        &root,
        "outer",
        r#"
#define _GNU_SOURCE
#include <stdint.h>
#include <pthread.h>
#include <time.h>
#include <stdlib.h>
extern uint64_t invoke_callback(uint64_t);
static uint64_t result=UINT64_MAX;
static void *worker(void *ignored) { result=invoke_callback(41); return 0; }
__attribute__((constructor)) static void initialize(void) {
    pthread_t thread;
    if(pthread_create(&thread,0,worker,0)) _Exit(91);
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME,&deadline);
    deadline.tv_sec+=3;
    if(pthread_timedjoin_np(thread,0,&deadline)) _Exit(92);
}
uint64_t outer_value(void) { return result; }
"#,
        true,
    );
    let mut types = Types::new();
    let u64 = types.primitive(jai_semantic_model::PrimitiveType::U64);
    let refusal = Arc::new(std::sync::Mutex::new(None));
    let callback_refusal = Arc::clone(&refusal);
    let callback_path = nested_path.clone();
    let creator = std::thread::current().id();
    let registration = crate::callback(
        types.signature(&[u64], Some(u64), None),
        |_, _fp| Some(99u64.into()),
        move |arguments, _fp| {
            assert_ne!(std::thread::current().id(), creator);
            assert_eq!(arguments, [41u64.into()]);
            let mut store = LibraryStore::new();
            let crate::LibraryLoadPreparation::Open(load) = store
                .prepare_load(&ResolvedLibraryRequest::External(
                    LinkerLibraryIdentity::Path(callback_path.clone()),
                ))
                .unwrap()
            else {
                panic!("the worker's provider is still cold");
            };
            let error = store
                .complete_load(load.perform(
                    crate::NativeLoaderAdmission::Callback,
                    &crate::NativeEnvironment::ordinary(),
                ))
                .unwrap()
                .expect_err("a constructor worker must not wait for its parent's loader lock");
            *callback_refusal.lock().unwrap() = Some(error.to_string());
            Some(0u64.into())
        },
    )
    .unwrap();
    let mut store = LibraryStore::new();
    let bridge = load(&mut store, &bridge_path);
    // SAFETY: registration retains the matching callback until the fixture closes.
    unsafe { set_callback(&store, bridge, &mut types, registration.address()) };
    let outer = load(&mut store, &outer_path);
    assert_eq!(
        // SAFETY: the loaded fixture exports outer_value as () -> u64.
        unsafe { call_u64(&store, outer, "outer_value", &mut types) },
        0
    );
    let error = refusal
        .lock()
        .unwrap()
        .clone()
        .expect("the worker reported its refusal");
    assert!(error.contains("another thread"), "{error}");
    assert!(!marker.exists(), "the refused load ran native constructors");
    let nested = load(&mut store, &nested_path);
    assert_eq!(
        // SAFETY: the loaded fixture exports nested_lookup as () -> u64.
        unsafe { call_u64(&store, nested, "nested_lookup", &mut types) },
        73
    );
    assert_eq!(std::fs::read(&marker).unwrap(), b"N");
    assert!(matches!(
        registration.unregister(),
        crate::CallbackRetirement::Quiescent
    ));
    store.unload(nested).unwrap();
    store.unload(outer).unwrap();
    store.unload(bridge).unwrap();
}

#[test]
fn first_use_runs_each_library_constructor_in_request_order() {
    let root = TestRoot::new("ffi-constructor-order");
    let trace = root.join("constructors.log");
    let c_trace = format!("{:?}", trace.to_string_lossy());
    let source = |marker: char| {
        format!(
            r#"
#include <fcntl.h>
#include <unistd.h>
__attribute__((constructor)) static void record_constructor(void) {{
    int fd = open({c_trace}, O_CREAT | O_WRONLY | O_APPEND, 0600);
    if (fd >= 0) {{ char marker = '{marker}'; (void) write(fd, &marker, 1); close(fd); }}
}}
"#
        )
    };
    let first_path = compile_shared(&root, "first", &source('A'), false);
    let second_path = compile_shared(&root, "second", &source('B'), false);
    let mut store = LibraryStore::new();
    let first = load(&mut store, &first_path);
    assert_eq!(std::fs::read(&trace).unwrap(), b"A");
    let second = load(&mut store, &second_path);
    assert_eq!(std::fs::read(&trace).unwrap(), b"AB");
    store.unload(first).unwrap();
    store.unload(second).unwrap();
}

#[test]
// Compiler lookups own this thread's dlerror state and return their
// own lookup error through FfiError before later native code runs.
fn symbol_lookup_clears_loader_errors_before_later_native_calls() {
    let root = TestRoot::new("ffi-dlerror-owned-by-compiler-lookup");
    let path = compile_shared(
        &root,
        "symbol",
        "#include <dlfcn.h>\n#include <stddef.h>\n#include <stdint.h>\nuint64_t visible_symbol(void) { return 73; }\nint native_dlerror_is_clear(void) { return dlerror() == NULL; }\n",
        false,
    );
    let mut store = LibraryStore::new();
    let library = load(&mut store, &path);
    let mut types = Types::new();
    let s32 = types.primitive(jai_semantic_model::PrimitiveType::S32);
    let native_error_state = store.symbol(library, "native_dlerror_is_clear").unwrap();
    let native_error_signature = types.signature(&[], Some(s32), None);
    // Resolve and call the native observer before priming loader state, so its
    // PLT entry is already bound when the later dlerror checks run.
    // SAFETY: the fixture exports this no-argument integer function and the
    // library remains loaded during the call.
    let _ = unsafe {
        crate::call(
            &native_error_signature,
            native_error_state.clone(),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();

    let missing_library = CString::new(format!("{}_missing.so", root.path().display())).unwrap();
    // SAFETY: the path is NUL-terminated, and failure leaves dlerror pending
    // for this thread without requiring a handle to be closed.
    let missing_handle = unsafe { libc::dlopen(missing_library.as_ptr(), libc::RTLD_NOW) };
    assert!(
        missing_handle.is_null(),
        "the pending-error library is absent"
    );

    let visible = store
        .symbol(library, "visible_symbol")
        .expect("the existing symbol resolves while a prior loader error is pending");
    drop(visible);
    // SAFETY: this native function calls dlerror on the same thread after
    // LibraryStore completed its successful symbol lookup.
    let after_success = unsafe {
        crate::call(
            &native_error_signature,
            native_error_state.clone(),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert!(
        scalar::<i32>(after_success) != 0,
        "native code must not observe the stale error after a successful compiler lookup"
    );

    let missing_symbol = format!("jai_ffi_hidden_lookup_missing_{}", std::process::id());
    let error = store
        .symbol(library, &missing_symbol)
        .expect_err("the test symbol is absent");
    let message = error.to_string();
    assert!(message.contains(&missing_symbol), "{message}");
    assert!(message.contains("undefined symbol"), "{message}");
    // SAFETY: the FFI owner captured and cleared its lookup error before
    // returning; the already-resolved native observer checks the remaining TLS.
    let after_failure = unsafe {
        crate::call(
            &native_error_signature,
            native_error_state.clone(),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert!(
        scalar::<i32>(after_failure) != 0,
        "native code must not observe the compiler-owned symbol error after it was returned"
    );
    drop(native_error_state);
    store.unload(library).unwrap();
}

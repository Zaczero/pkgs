//! Compilation owns managed threads and native callback results across workspaces.
use std::fs;

use jai_test_support::TestRoot;

use super::{assert_success, jai};

#[cfg(target_os = "linux")]
mod loader {
    use std::process::Command;
    use std::time::Duration;

    use jai_test_support::require_host_tool;

    use super::{TestRoot, assert_success, fs};

    #[test]
    fn constructor_callback_cannot_join_or_start_managed_threads() {
        let root = TestRoot::new("ctfe-thread-constructor");
        let cc = require_host_tool("cc");
        fs::write(root.join("bridge.c"), BRIDGE).unwrap();
        fs::write(root.join("constructor.c"), CONSTRUCTOR).unwrap();
        fs::write(root.join("main.jai"), SOURCE).unwrap();

        // Both the Jai foreign calls and the constructor must use the same bridge
        // image. Put the exact path in DT_NEEDED so this needs no loader search path.
        let soname = root.path().canonicalize().unwrap().join("libbridge.so");
        assert_success(
            &Command::new(&cc)
                .current_dir(root.path())
                .args([
                    "-shared", "-fPIC", "-pthread", "-Xlinker", "-soname", "-Xlinker",
                ])
                .arg(soname)
                .args(["bridge.c", "-o", "libbridge.so"])
                .output()
                .unwrap(),
        );
        assert_success(
            &Command::new(&cc)
                .current_dir(root.path())
                .args([
                    "-shared",
                    "-fPIC",
                    "-Wl,--no-undefined",
                    "constructor.c",
                    "-L.",
                    "-lbridge",
                    "-o",
                    "libconstructor.so",
                ])
                .output()
                .unwrap(),
        );

        // A native constructor can wedge outside any VM instruction budget.
        let output = jai_process::run_command_builder_with_timeout(
            Command::new(env!("CARGO_BIN_EXE_jai"))
                .current_dir(root.path())
                .env_remove("JAI_MODULES_DIR")
                .args(["meta", "main.jai", "-j", "1", "--quiet"]),
            Duration::from_secs(30),
            "constructor callback",
        )
        .unwrap();
        assert_success(&output);
    }

    const BRIDGE: &str = r#"
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>

typedef int64_t (*Callback)(void);
static Callback callback;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;
static int entered, released;

void register_callback(Callback cb) { callback = cb; }
int64_t invoke_callback(void) { return callback(); }

// A single warmed symbol owns the rendezvous. After release the worker
// returns without any further native calls or cold symbol resolution.
void gate(int phase) {
    pthread_mutex_lock(&lock);
    switch (phase) {
        case 0: // Reset between joined workers, also warm the symbol.
            entered = released = 0;
            break;
        case 1: // Worker enters and waits for the callback to release it.
            entered = 1;
            pthread_cond_broadcast(&ready);
            while (!released) pthread_cond_wait(&ready, &lock);
            break;
        case 2: // Foreground waits for worker entry before calling native code.
            while (!entered) pthread_cond_wait(&ready, &lock);
            break;
        case 3: // Callback allows the worker to return.
            released = 1;
            pthread_cond_broadcast(&ready);
            break;
        default:
            abort();
    }
    pthread_mutex_unlock(&lock);
}
"#;

    const CONSTRUCTOR: &str = r#"
#include <stdint.h>

extern int64_t invoke_callback(void);
static int64_t observation;
__attribute__((constructor)) static void initialize(void) {
    observation = invoke_callback();
}
int64_t constructor_observation(void) { return observation; }
"#;

    const SOURCE: &str = r#"
#import "Basic";
#import "Compiler";
#import "Thread";

Bridge :: #library "./libbridge.so";
Constructor :: #library "./libconstructor.so";
Callback :: #type () -> s64 #c_call;
register_callback :: (cb: Callback) #foreign Bridge;
invoke_callback :: () -> s64 #foreign Bridge;
gate :: (phase: s32) #foreign Bridge;
constructor_observation :: () -> s64 #foreign Constructor;

worker: Thread;
spare: Thread;

gated_work :: (t: *Thread) -> s64 {
    gate(1);
    return 73;
}
spare_work :: (t: *Thread) -> s64 { return 17; }

try_thread_operations :: () -> s64 #c_call {
    c: #Context;
    push_context c {
        gate(3);
        joined := thread_is_done(*worker, -1);
        // Use an initialized, idle thread: starting the still-running worker
        // would return false even outside a loader callback.
        started := thread_start(*spare);
        if !joined && !started return -1;
        if !joined return -2;
        if !started return -3;
        return worker.return_value;
    }
}

#run {
    opts := get_build_options();
    opts.output_type = .NO_OUTPUT;
    set_build_options(opts);

    gate(0);
    register_callback(try_thread_operations);
    assert(thread_init(*worker, gated_work));
    assert(thread_init(*spare, spare_work));
    assert(thread_start(*worker));
    gate(2);
    observed := constructor_observation();
    assert(observed == -1, "constructor must refuse join and start; got %", observed);
    assert(worker.started && !worker.done, "refused join must leave the worker joinable");

    assert(thread_is_done(*worker, -1) && worker.return_value == 73);
    assert(thread_start(*spare));
    assert(thread_is_done(*spare, -1) && spare.return_value == 17);

    // Same callback, now invoked by an ordinary function in the warmed image.
    gate(0);
    assert(thread_start(*worker));
    gate(2);
    observed = invoke_callback();
    assert(observed == 73, "ordinary callback must join and start; got %", observed);
    assert(thread_is_done(*spare, -1) && spare.return_value == 17);
    thread_deinit(*spare);
    thread_deinit(*worker);
}
"#;
}

#[cfg(target_os = "linux")]
#[test]
fn foreign_callbacks_can_decode_a_shared_global_before_the_creator_runs_their_body() {
    let root = TestRoot::new("cold-callback-global");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Compiler";
#import "Atomics";
P :: #import "POSIX";
#run { o := get_build_options(); o.output_type = .NO_OUTPUT; set_build_options(o); }
count: s64;
worker :: (unused: *void) -> *void #c_call {
    atomic_increment(*count);
    return null;
}
probe :: () -> bool {
    count = 17;
    workers: [2] P.pthread_t;
    for * workers if P.pthread_create(it, null, worker, null) != 0 return false;
    deadline: P.timespec;
    if P.clock_gettime(.CLOCK_REALTIME, *deadline) != 0 return false;
    deadline.tv_sec += 5;
    for workers if P.pthread_timedjoin_np(it, null, *deadline) != 0 return false;
    return count == 19;
}
#assert #run probe();
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["main.jai", "-j", "1"]));
}

#[cfg(target_os = "linux")]
#[test]
fn foreign_callbacks_deliver_output_and_stop_the_compilation_on_failure() {
    let root = TestRoot::new("foreign-worker");
    let src = r#"#import "Basic";
P :: #import "POSIX";
worker :: (arg: *void) -> *void #c_call {
    c: #Context;
    push_context c {
        print("worker began\n");
        WORK
        return null;
    }
}
probe :: () -> bool {
    h: P.pthread_t;
    if P.pthread_create(*h, null, worker, null) != 0 return false;
    deadline: P.timespec;
    if P.clock_gettime(.CLOCK_REALTIME, *deadline) != 0 return false;
    deadline.tv_sec += 5;
    if P.pthread_timedjoin_np(h, null, *deadline) != 0 return false;
    print("after join\n");
    return true;
}
#assert #run probe();
main :: () { print("launched\n"); }
"#;
    for (work, status) in [
        ("exit(0);", 0),
        ("exit(23);", 23),
        (r#"print("%\n", 17 / cast(s64) arg);"#, 1),
        ("", 0),
    ] {
        fs::write(root.join("main.jai"), src.replace("WORK", work)).unwrap();
        let output = jai(&root, &[
            "run",
            "main.jai",
            "-j",
            "1",
            "--quiet",
            "--no-color",
        ]);
        assert_eq!(output.status.code(), Some(status), "{output:?}");
        let expected = if work.is_empty() {
            "worker began\nafter join\nlaunched\n"
        } else {
            "worker began\n"
        };
        assert_eq!(output.stdout, expected.as_bytes(), "{output:?}");
        if status == 1 {
            let diagnostic = String::from_utf8_lossy(&output.stderr);
            assert!(
                diagnostic.contains("main.jai:7,") && diagnostic.contains("division by zero"),
                "{diagnostic}"
            );
            assert_eq!(diagnostic.matches("Error:").count(), 1, "{diagnostic}");
        } else {
            assert!(output.stderr.is_empty(), "{output:?}");
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn foreign_callbacks_order_reentrant_and_worker_output_at_the_write() {
    let root = TestRoot::new("callback-order");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
#import "Thread";
#import "Compiler";
P :: #import "POSIX";
#run {o := get_build_options(); o.output_type = .NO_OUTPUT; set_build_options(o);}
entered, resume, done: Semaphore;
job :: (t: *Thread) -> s64 {
    signal(*entered);
    if !wait_for(*resume, seconds_to_apollo(5)) return 3;
    print("worker\n");
    if !signal(*done) return 4;
    return 17;
}
action :: () #c_call {
    c: #Context;
    push_context c {
        print("first\n");
        assert(signal(*resume));
        assert(wait_for(*done, seconds_to_apollo(5)));
        print("last\n");
    }
}
#run {
    once: P.pthread_once_t;
    current_time_monotonic();
    sleep_milliseconds(1);
    assert(init(*entered) && init(*resume) && init(*done));
    t: Thread;
    assert(thread_init(*t, job) && thread_start(*t));
    assert(wait_for(*entered, seconds_to_apollo(4)));
    assert(P.pthread_once(*once, action) == 0);
    assert(thread_is_done(*t, 3000) && t.return_value == 17);
    thread_deinit(*t);
    print("complete\n");
}
"#,
    )
    .unwrap();
    let output = jai(&root, &["meta", "main.jai", "-j", "1", "--quiet"]);
    assert_success(&output);
    assert_eq!(output.stdout, b"first\nworker\nlast\ncomplete\n");
}

#[test]
fn run_threads_keep_context_and_temporary_storage_across_restart() {
    let root = TestRoot::new("managed-thread");
    fs::write(root.join("main.jai"),r#"
#import "Basic";
#import "Thread";
#import "Compiler";
#import "Atomics";
#run { o := get_build_options(); o.output_type = .NO_OUTPUT; set_build_options(o); }
#add_context role: s64;
flags: [2] s64;
job :: (t: *Thread) -> s64 {
    i := context.role;
    if context.thread_index != t.index || !talloc(80) || t.data != *flags[i] return 1;
    atomic_write(*flags[i], 1);
    for 0..499 {
        if atomic_read(*flags[i]) == 2 return i - 4294967301;
        sleep_milliseconds(10);
    }
    return 2;
}
probe :: () -> bool {
    workers: [2] Thread;
    for * workers {
        if !thread_init(it, job) return false;
        it.starting_context.role = it_index;
        it.data = *flags[it_index];
    }
    for 0..1 {
        for * workers {
            atomic_write(*flags[it_index], 0);
            if !thread_start(it) return false;
        }
        for 0..299 {
            if atomic_read(*flags[0]) == 1 && atomic_read(*flags[1]) == 1 break;
            sleep_milliseconds(10);
        }
        for * workers {
            if atomic_read(*flags[it_index]) != 1 || thread_is_done(it) || thread_is_done(it, 1) return false;
        }
        for 0..1 {
            i := 1-it;
            t := *workers[i];
            atomic_write(*flags[i], 2);
            if !thread_is_done(t, 3000) || t.return_value != i - 4294967301 return false;
        }
    }
    for * workers thread_deinit(it);
    return true;
}
#assert #run probe();
"#).unwrap();
    assert_success(&jai(&root, &["main.jai", "-j", "1"]));
}

#[test]
fn run_sync_never_exposes_the_enclosing_allocation_to_native_writes() {
    let root = TestRoot::new("run-thread-sync");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
#import "Compiler";
#import "Thread";
#run { o := get_build_options(); o.output_type = .NO_OUTPUT; set_build_options(o); }
State :: struct { thread: Thread; mutex: Mutex; entered, release: Semaphore; value: s64; }
job :: (thread: *Thread) -> s64 {
    s := cast(*State) thread.data;
    if !signal(*s.entered) || !wait_for(*s.release, seconds_to_apollo(5)) return 1;
    lock(*s.mutex);
    defer unlock(*s.mutex);
    return s.value;
}
probe :: () -> bool {
    s: State;
    if !init(*s.mutex) || !init(*s.entered, 1) || !init(*s.release) return false;
    if !wait_for(*s.entered) || wait_for(*s.entered, milliseconds_to_apollo(0)) return false;
    if !thread_init(*s.thread, job) return false;
    s.thread.data = *s;
    if !thread_start(*s.thread) || !wait_for(*s.entered, seconds_to_apollo(5)) return false;
    lock(*s.mutex);
    if !signal(*s.release) || thread_is_done(*s.thread, 10) return false;
    s.value = 42;
    unlock(*s.mutex);
    if !thread_is_done(*s.thread, 3000) || s.thread.return_value != 42 return false;
    thread_deinit(*s.thread);
    destroy(*s.release);
    destroy(*s.entered);
    destroy(*s.mutex);
    return true;
}
#assert #run probe();
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["main.jai", "-j", "1"]));
}

#[test]
fn unjoined_run_thread_is_reported_at_shutdown() {
    let root = TestRoot::new("unjoined-thread");
    fs::write(
        root.join("child.jai"),
        r#"#import "Basic";
#import "Thread";
t: Thread;
entered: Semaphore;
mutex: Mutex;
gate: Condition_Variable;
job :: (t: *Thread) -> s64 {
    lock(*mutex);
    signal(*entered);
    while true wait(*gate, *mutex);
    return 3;
}
#run {
    assert(init(*entered) && init(*gate) && init(*mutex));
    assert(thread_init(*t, job) && thread_start(*t));
    assert(wait_for(*entered, seconds_to_apollo(4)));
    // The worker has registered its wait when the controller gets this lock.
    lock(*mutex);
    unlock(*mutex);
    assert(!thread_is_done(*t, 1));
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#import "Basic";
#run {
    w := compiler_create_workspace("late-owner");
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("child.jai", w);
    completed := false;
    for 0..1023 {
        m := compiler_wait_for_message();
        assert(m != null);
        if m.kind != .COMPLETE continue;
        assert((cast(*Message_Complete)m).error_code == .NONE);
        completed = true;
        break;
    }
    assert(completed);
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
    print("child closed\n");
}
"#,
    )
    .unwrap();
    let output = jai_process::run_command_builder_with_timeout(
        std::process::Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(root.path())
            .env_remove("JAI_MODULES_DIR")
            .args([
                "meta",
                "build.jai",
                "-j",
                "1",
                "--quiet",
                "--diagnostics-jsonl-v1",
            ]),
        std::time::Duration::from_secs(20),
        "shutdown of an unjoined condition waiter",
    )
    .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(output.stderr, b"child closed\n", "{output:?}");
    let rows: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let errors: Vec<_> = rows
        .iter()
        .filter(|row| row["severity"] == "error")
        .collect();
    assert_eq!(errors.len(), 1, "{rows:?}");
    let error = errors[0];
    assert_eq!(error["workspace"]["name"], "late-owner");
    assert_eq!(error["message"], "#run ended with an unjoined Thread");
    assert!(rows.iter().any(|source| {
        source["reference"] == error["source_ref"]
            && source["path"]
                .as_str()
                .is_some_and(|path| path.ends_with("child.jai"))
    }));
}

#[cfg(target_os = "linux")]
#[test]
fn foreign_callbacks_cannot_excuse_an_independent_unjoined_thread() {
    let root = TestRoot::new("callback-and-unjoined-thread");
    let source = r#"#import "Basic";
#import "Thread";
#import "Compiler";
P :: #import "POSIX";
#run {o := get_build_options(); o.output_type = .NO_OUTPUT; set_build_options(o);}
entered, gate: Semaphore;
t: Thread;
job :: (t: *Thread) -> s64 { signal(*entered); wait_for(*gate, seconds_to_apollo(6)); return 3; }
quit :: (a: *void) -> *void #c_call {
    c: #Context;
    push_context c { print("callback quitting\n"); exit(CODE); }
    return null;
}
#run {
    assert(init(*entered) && init(*gate));
    assert(thread_init(*t, job) && thread_start(*t));
    assert(wait_for(*entered, seconds_to_apollo(4)) && !thread_is_done(*t, 1));
    h: P.pthread_t;
    assert(P.pthread_create(*h, null, quit, null) == 0);
    until: P.timespec;
    assert(P.clock_gettime(.CLOCK_REALTIME, *until) == 0);
    until.tv_sec += 4;
    P.pthread_timedjoin_np(h, null, *until);
    print("foreground continued\n");
}
"#;
    for (code, expected) in [(0, 1), (23, 23)] {
        fs::write(
            root.join("main.jai"),
            source.replace("CODE", &code.to_string()),
        )
        .unwrap();
        let output = jai(&root, &[
            "meta",
            "main.jai",
            "-j",
            "1",
            "--quiet",
            "--no-color",
        ]);
        assert_eq!(output.status.code(), Some(expected), "{output:?}");
        assert_eq!(output.stdout, b"callback quitting\n", "{output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("unjoined Thread"), "{error}");
        assert_eq!(error.matches("Error:").count(), 1, "{error}");
    }
}

#[test]
fn run_threads_join_a_group_before_reading_its_results() {
    let root = TestRoot::new("ctfe-group");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
#import "Thread";
#import "Compiler";
#run { o := get_build_options(); o.output_type = .NO_OUTPUT; set_build_options(o); }
add :: (g: *Thread_Group, t: *Thread, ptr: *void) -> Thread_Continue_Status {
    n := cast(*int)ptr;
    n.* += 7;
    return .CONTINUE;
}
probe :: () -> bool {
    group: Thread_Group;
    if !init(*group, 2, add) return false;
    numbers := int.[20,30,40];
    for * numbers if !add_work(*group, it) return false;
    if !start(*group) || !shutdown(*group) return false;
    work := get_completed_work(*group);
    return work.count == 3 && numbers[0] == 27 && numbers[1] == 37 && numbers[2] == 47;
}
#assert #run probe();
"#,
    )
    .unwrap();
    // In `meta` only children would be cross-target. Run the group in a
    // direct cross build, where target pthread_t or HANDLE is not a host ID.
    let cross = if cfg!(windows) {
        "linux-x64"
    } else {
        "windows-x64"
    };
    for args in [&["build", "main.jai", "-j", "1"][..], &[
        "build", "main.jai", "-j", "1", "--target", cross,
    ]] {
        assert_success(&jai(&root, args));
    }
}

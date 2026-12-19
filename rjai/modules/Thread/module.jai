// Threads, mutexes, condition variables, semaphores and Thread_Group on native platforms.
//
// A native thread starts with no Jai context. Each Thread carries the context it was
// initialized with, and its entry point pushes that context before calling the
// Thread_Proc, so the worker allocates, logs and reads context.thread_index as
// the caller arranged. Callers may patch starting_context between thread_init
// and thread_start. Keep the Thread stationary and serialize its lifecycle
// operations on the owning side. The worker borrows its context and data until
// joined; handle, started, done and return_value are owner-side state.
//
// Each start exclusively borrows starting_context.temporary_storage through
// successful join. Keep that pointer and its existing prefix intact. The
// procedure's scratch is reclaimed on return; exit callbacks then have fresh
// scratch until join. Neither may reset the arena below the starting mark.
// A borrowed arena is yours again after join. The embedded arena, including
// any overflow allocated between runs, belongs to Thread through deinit.
// Providers must support release on the worker or joining thread, remain
// valid through the corresponding release and not use the arena being freed.
//
// During #run the handle is opaque, not an OS handle. Join all started
// workers before compilation ends. The same lifetime and synchronization
// rules apply. Keep storage containing Thread or synchronization objects
// private to the VM, including their enclosing allocations. Serialize init
// and destroy; keep each object stationary until all operations finish.
// Don't carry initialized synchronization objects or groups into native code via
// #no_reset. Their live state belongs to the stage that initialized them.
// During native load or symbol lookup, a #run callback from C cannot start
// or join a live thread, start a group or request group shutdown. These
// operations return false; retry outside the callback.

#import "Basic";

#scope_file

Atomics :: #import "Atomics";
#if OS == .WINDOWS && (CPU == .X64 || CPU == .ARM64) {
    W :: #import "Windows";
    Native_Handle :: W.HANDLE;
    Native_Mutex :: struct { ptr: *void; } // SRWLOCK
    Condition :: struct { ptr: *void; }    // CONDITION_VARIABLE
    Native_Semaphore :: W.HANDLE;
    Entry_Result :: u32;
} else #if (OS == .LINUX || OS == .MACOS) && (CPU == .X64 || CPU == .ARM64) {
    #if OS == .MACOS {
        #import "Darwin";
        Native_Semaphore :: struct {
            mutex: pthread_mutex_t;
            available: pthread_cond_t;
            count: s32;
        }
    } else {
        #import "POSIX";
        Native_Semaphore :: sem_t;
    }
    Native_Handle :: pthread_t;
    Native_Mutex :: pthread_mutex_t;
    Condition :: pthread_cond_t;
    Entry_Result :: *void;
} else {
    #load "../POSIX/requires_native.jai";
}
#import "Runtime_Support_Crash_Handler";

#scope_export

Thread_Proc :: #type (thread: *Thread) -> s64;

Thread :: struct {
    index: u32;
    proc: Thread_Proc;
    data: *void;
    starting_context: Context;
    starting_temporary_storage: Temporary_Storage;
    allocator_used_for_temporary_storage: Allocator;
    // Set when this thread is one of a Thread_Group's workers.
    worker_info: *Worker_Info;

    handle: Native_Handle;
    #if OS == .MACOS {
        finished: dispatch_semaphore_t;
        join_group: *void;
        join_error: s32;
    }
    started: bool; // Busy without a handle while acquiring or releasing storage.
    done: bool;
    return_value: s64;
    // The temporary arena thread_init allocated, which thread_deinit frees.
    // Null with borrowed storage or a zero-size initial arena.
    owned_temporary_storage: *u8;
    // Every successful join restores this start-of-epoch mark. Native exit
    // callbacks still run inside the thread lifetime and may use its Context.
    temporary_storage_mark: Temporary_Storage_State;
}

thread_init :: (thread: *Thread, proc: Thread_Proc, temporary_storage_size: s32 = 16384, starting_temporary_storage: *Temporary_Storage = null) -> bool {
    if !thread || !proc || thread.started || thread.proc || temporary_storage_size < 0 return false;

    thread.done = false;
    thread.return_value = 0;
    thread.starting_temporary_storage = .{};
    thread.allocator_used_for_temporary_storage = .{};

    thread.index = Atomics.atomic_increment(*next_thread_index);
    while !thread.index thread.index = Atomics.atomic_increment(*next_thread_index);

    thread.starting_context = context;
    thread.starting_context.thread_index = thread.index;

    thread.starting_context.stack_trace = null;
    thread.starting_context.temporary_storage = *thread.starting_temporary_storage;
    if starting_temporary_storage {
        // Exclusive borrow through join. Do not copy arena bookkeeping or pages.
        thread.starting_context.temporary_storage = starting_temporary_storage;
    } else if temporary_storage_size > 0 {
        // The allocator can call back into the owner before proc is published.
        thread.started = true;
        defer thread.started = false;
        owner := context.allocator;
        buffer := cast(*u8) alloc(temporary_storage_size, owner);
        if !buffer return false;
        thread.owned_temporary_storage = buffer;
        thread.allocator_used_for_temporary_storage = owner;
        set_initial_data(*thread.starting_temporary_storage, temporary_storage_size, buffer);
    }
    thread.proc = proc;
    return true;
}

thread_start :: (thread: *Thread) -> bool {
    if !thread || thread.started || !thread.proc || thread.handle return false;

    // starting_context may be deliberately adjusted after thread_init. Capture
    // the storage boundary only when the corresponding epoch starts.
    if !thread.starting_context.temporary_storage {
        thread.starting_context.temporary_storage = *thread.starting_temporary_storage;
    }
    thread.temporary_storage_mark = get_temporary_storage_mark_for(
        thread.starting_context.temporary_storage,
    );
    thread.done = false;
    thread.return_value = 0;
    thread.started = true;
    if #compile_time {
        thread.handle = cast(Native_Handle) run_thread_start(thread, run_thread);
        if thread.handle return true;
        thread.started = false;
        thread.done = true;
        return false;
    }
    #if OS == .WINDOWS {
        thread.handle = cast(W.HANDLE) _beginthreadex(null, 0, thread_entry, thread, 0, null);
        if thread.handle return true;
    } else {
        #if OS == .MACOS {
            thread.finished = dispatch_semaphore_create(0);
            if !thread.finished {
                thread.started = false;
                thread.done = true;
                return false;
            }
        }
        if pthread_create(*thread.handle, null, thread_entry, thread) == 0 return true;
        #if OS == .MACOS {
            dispatch_release(thread.finished);
            thread.finished = null;
        }
        thread.handle = cast(Native_Handle) 0;
    }
    thread.started = false;
    thread.done = true;
    return false;
}

// Waits up to `milliseconds` for the thread to finish, forever when negative,
// and reaps it once it has. A thread that has not finished stays joinable.
thread_is_done :: (thread: *Thread, milliseconds: s64 = 0) -> bool {
    if !thread return true;
    if !thread.handle return thread.done;

    if #compile_time {
        if !run_thread_join(thread, cast(u64) thread.handle, milliseconds) return false;
    } else {
        #if OS == .WINDOWS {
            // IDs may be reused after exit. Even an apparent self-join must
            // accept a signaled handle belonging to a former thread.
            if milliseconds < 0 && GetThreadId(thread.handle) == W.GetCurrentThreadId() {
                if !wait_handle(thread.handle, 0) return false;
            } else if !wait_handle(thread.handle, milliseconds) return false;
            if W.CloseHandle(thread.handle) == .FALSE return false;
        } else #if OS == .MACOS {
            if !join_darwin(thread, milliseconds) return false;
            dispatch_release(thread.finished);
            thread.finished = null;
        } else {
            result: s32;
            if milliseconds < 0 {
                result = pthread_join(thread.handle, null);
            } else if milliseconds == 0 {
                result = pthread_tryjoin_np(thread.handle, null);
            } else {
                deadline := realtime_deadline(milliseconds / 1000, (milliseconds % 1000) * 1_000_000);
                result = pthread_timedjoin_np(thread.handle, null, *deadline);
            }
            if result != 0 return false;
        }
    }
    // The OS/VM join is the lifetime boundary, not the return from Thread_Proc:
    // native exit callbacks can still allocate through starting_context.
    // Consume the handle before calling providers. Until restoration finishes
    // recursive lifecycle calls see a busy thread, never a stale handle.
    thread.handle = cast(Native_Handle) 0;
    set_temporary_storage_mark_for(thread.starting_context.temporary_storage, thread.temporary_storage_mark);
    thread.started = false;
    thread.done = true;
    return true;
}

// Join and release the embedded arena, never the caller's borrowed prefix.
thread_deinit :: (thread: *Thread) {
    if !thread || (thread.started && !thread_is_done(thread, -1)) return;
    // As in join, stay busy while calling providers, including for the base.
    thread.started = true;
    thread.done = false;
    set_temporary_storage_mark_for(*thread.starting_temporary_storage, .{});
    if thread.owned_temporary_storage {
        free(thread.owned_temporary_storage, thread.allocator_used_for_temporary_storage);
    }
    thread.* = .{};
}

Mutex :: struct {
    mutex: Native_Mutex;
    initted: bool;
    // During #run the mutex holds one permit when unlocked.
    #overlay(mutex) vm_lock: s32 = ---;
}

// `name` and `order` identify the mutex for lock-order checking, which this
// implementation does not perform.
init :: (mutex: *Mutex, name := "", order: s32 = -1) -> bool {
    if !mutex || mutex.initted return false;
    if #compile_time {
        Atomics.atomic_write(*mutex.vm_lock, 1);
        mutex.initted = true;
        return true;
    }
    #if OS == .WINDOWS {
        mutex.mutex = .{}; // SRWLOCK_INIT
        mutex.initted = true;
    } else {
        mutex.initted = pthread_mutex_init(*mutex.mutex, null) == 0;
    }
    return mutex.initted;
}

destroy :: (mutex: *Mutex) {
    if !mutex || !mutex.initted return;
    #if OS != .WINDOWS {
        if !#compile_time && pthread_mutex_destroy(*mutex.mutex) != 0 return;
    }
    mutex.initted = false;
}

lock :: (mutex: *Mutex) {
    if !mutex || !mutex.initted return;
    if #compile_time {
        run_thread_acquire(*mutex.vm_lock, -1);
        return;
    }
    #if OS == .WINDOWS { AcquireSRWLockExclusive(*mutex.mutex); }
    else { pthread_mutex_lock(*mutex.mutex); }
}

unlock :: (mutex: *Mutex) {
    if !mutex || !mutex.initted return;
    if #compile_time {
        run_thread_release(*mutex.vm_lock, 1);
        return;
    }
    #if OS == .WINDOWS { ReleaseSRWLockExclusive(*mutex.mutex); }
    else { pthread_mutex_unlock(*mutex.mutex); }
}

// Change the predicate while holding the same mutex used by all waiters.
// Notify under that lock or after releasing it.
Condition_Variable :: struct {
    condition: Condition;
    initted: bool;
}

init :: (condition: *Condition_Variable) -> bool {
    if !condition || condition.initted return false;
    condition.initted = init_condition(*condition.condition);
    return condition.initted;
}

destroy :: (condition: *Condition_Variable) {
    if !condition || !condition.initted return;
    #if OS != .WINDOWS {
        if !#compile_time && pthread_cond_destroy(*condition.condition) != 0 return;
    }
    condition.initted = false;
}

// Enter with the mutex held. Atomically release it and wait, then reacquire
// it before returning. Always loop on the predicate: wakes can be spurious.
wait :: (condition: *Condition_Variable, mutex: *Mutex) -> bool {
    if !condition || !condition.initted || !mutex || !mutex.initted return false;
    return wait_condition(*condition.condition, mutex);
}

// Select one or all current waiters. Notifications are not stored.
wake :: (condition: *Condition_Variable) {
    if !condition || !condition.initted return;
    notify_condition(*condition.condition, false);
}

wake_all :: (condition: *Condition_Variable) {
    if !condition || !condition.initted return;
    notify_condition(*condition.condition, true);
}

Semaphore :: struct {
    semaphore: Native_Semaphore;
    initted: bool;
    #overlay(semaphore) vm_count: s32 = ---;
}

init :: (semaphore: *Semaphore, initial_count: s32 = 0) -> bool {
    if !semaphore || semaphore.initted || initial_count < 0 return false;
    if #compile_time {
        Atomics.atomic_write(*semaphore.vm_count, initial_count);
        semaphore.initted = true;
        return true;
    }
    #if OS == .WINDOWS {
        semaphore.semaphore = CreateSemaphoreW(null, initial_count, S32_MAX, null);
        if !semaphore.semaphore return false;
    } else #if OS == .MACOS {
        // Unlike a dispatch semaphore, this can be destroyed with fewer
        // permits than the initial count, including zero after a final wait.
        state := *semaphore.semaphore;
        if pthread_mutex_init(*state.mutex, null) != 0 return false;
        if pthread_cond_init(*state.available, null) != 0 {
            pthread_mutex_destroy(*state.mutex);
            return false;
        }
        state.count = initial_count;
    } else {
        if sem_init(*semaphore.semaphore, 0, xx initial_count) != 0 return false;
    }
    semaphore.initted = true;
    return true;
}

// The caller must have finished all operations, including waiting threads.
destroy :: (semaphore: *Semaphore) {
    if !semaphore || !semaphore.initted return;
    if #compile_time { semaphore.initted = false; return; }
    #if OS == .WINDOWS {
        if W.CloseHandle(semaphore.semaphore) == .FALSE return;
        semaphore.semaphore = null;
    } else #if OS == .MACOS {
        if pthread_cond_destroy(*semaphore.semaphore.available) != 0 return;
        if pthread_mutex_destroy(*semaphore.semaphore.mutex) != 0 return;
    } else {
        if sem_destroy(*semaphore.semaphore) != 0 return;
    }
    semaphore.initted = false;
}

signal :: (semaphore: *Semaphore) -> bool {
    if !semaphore || !semaphore.initted return false;
    if #compile_time return run_thread_release(*semaphore.vm_count, S32_MAX);
    #if OS == .WINDOWS {
        return ReleaseSemaphore(semaphore.semaphore, 1, null) != .FALSE;
    } else #if OS == .MACOS {
        state := *semaphore.semaphore;
        if pthread_mutex_lock(*state.mutex) != 0 return false;
        defer pthread_mutex_unlock(*state.mutex);
        if state.count == S32_MAX return false;
        if pthread_cond_signal(*state.available) != 0 return false;
        state.count += 1;
        return true;
    } else {
        return sem_post(*semaphore.semaphore) == 0;
    }
}

wait_for :: (semaphore: *Semaphore) -> bool {
    if !semaphore || !semaphore.initted return false;
    if #compile_time return run_thread_acquire(*semaphore.vm_count, -1);
    #if OS == .WINDOWS {
        return wait_handle(semaphore.semaphore, -1);
    } else #if OS == .MACOS {
        return acquire_permit(*semaphore.semaphore, null);
    } else {
        while true {
            if sem_wait(*semaphore.semaphore) == 0 return true;
            if errno() != EINTR return false;
        }
    }
}

// Blocks for at most `timeout`; false when it passes without a count.
wait_for :: (semaphore: *Semaphore, timeout: Apollo_Time) -> bool {
    if !semaphore || !semaphore.initted || timeout.high < 0 return false;
    if #compile_time {
        nanoseconds, fits := to_nanoseconds(timeout);
        if !fits nanoseconds = S64_MAX;
        return run_thread_acquire(*semaphore.vm_count, nanoseconds);
    }
    #if OS == .WINDOWS {
        milliseconds, fits := to_milliseconds(timeout);
        if !fits milliseconds = S64_MAX;
        else if milliseconds < S64_MAX && milliseconds_to_apollo(milliseconds) < timeout milliseconds += 1;
        return wait_handle(semaphore.semaphore, milliseconds);
    } else {
        nanoseconds, fits := to_nanoseconds(timeout);
        if !fits nanoseconds = S64_MAX;
        deadline := realtime_deadline(nanoseconds / 1_000_000_000, nanoseconds % 1_000_000_000);
        #if OS == .MACOS {
            return acquire_permit(*semaphore.semaphore, *deadline);
        } else {
            while true {
                if sem_timedwait(*semaphore.semaphore, *deadline) == 0 return true;
                if errno() != EINTR return false;
            }
        }
    }
}

#load "group.jai";

#scope_module
// An opaque, nonzero host identity. A native loader callback gets zero
// when starting or joining threads might wait for the loader itself.
run_thread_caller :: () -> u64 #no_context #compiler;

#scope_file
run_thread_acquire :: (word: *s32, nanoseconds: s64) -> bool #no_context #compiler;
run_thread_release :: (word: *s32, limit: s64) -> bool #no_context #compiler;
run_thread_wake :: (condition: *Condition, all: bool) #no_context #compiler;
run_thread_condition_wait :: (condition: *Condition, mutex: *s32) #no_context #compiler;

notify_condition :: (condition: *Condition, $all: bool) {
    if #compile_time { run_thread_wake(condition, all); return; }
    #if all { wake_all_native(condition); }
    else { wake_one_native(condition); }
}

wait_condition :: (condition: *Condition, mutex: *Mutex) -> bool {
    if #compile_time {
        run_thread_condition_wait(condition, *mutex.vm_lock);
        lock(mutex);
        return true;
    }
    #if OS == .WINDOWS {
        return SleepConditionVariableSRW(condition, *mutex.mutex, INFINITE, 0) != .FALSE;
    } else {
        return pthread_cond_wait(condition, *mutex.mutex) == 0;
    }
}

next_thread_index: u32 = 1;

run_thread_start :: (thread: *Thread, entry: #type (thread: *Thread) #no_context) -> u64 #no_context #compiler;
run_thread_join :: (thread: *Thread, handle: u64, milliseconds: s64) -> bool #no_context #compiler;

run_thread :: (thread: *Thread) #no_context {
    result: s64;
    push_context thread.starting_context {
        defer set_temporary_storage_mark(thread.temporary_storage_mark);
        #if #exists(init_worker_if_enabled) { init_worker_if_enabled(); }
        result = thread.proc(thread);
    }
    thread.return_value = result;
}

thread_entry :: (argument: *void) -> Entry_Result #c_call {
    thread := cast(*Thread) argument;
    run_thread(thread);
    #if OS == .MACOS { dispatch_semaphore_signal(thread.finished); }
    return cast(Entry_Result) 0;
}

#if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    crt :: #system_library "libc";
    _beginthreadex :: (security: *void, stack_size: u32, start: #type (arg: *void) -> u32 #c_call, arg: *void, flags: u32, id: *u32) -> u64 #foreign crt;
    GetThreadId :: (handle: W.HANDLE) -> u32 #foreign kernel32;
    WaitForSingleObject :: (handle: W.HANDLE, milliseconds: u32) -> u32 #foreign kernel32;
    CreateSemaphoreW :: (security: *W.SECURITY_ATTRIBUTES, initial: s32, maximum: s32, name: *u16) -> W.HANDLE #foreign kernel32;
    ReleaseSemaphore :: (handle: W.HANDLE, count: s32, previous: *s32) -> W.BOOL #foreign kernel32;
    AcquireSRWLockExclusive :: (mutex: *Native_Mutex) #foreign kernel32;
    ReleaseSRWLockExclusive :: (mutex: *Native_Mutex) #foreign kernel32;
    SleepConditionVariableSRW :: (condition: *Condition, mutex: *Native_Mutex, milliseconds: u32, flags: u32) -> W.BOOL #foreign kernel32;
    WakeConditionVariable :: (condition: *Condition) #foreign kernel32;
    WakeAllConditionVariable :: (condition: *Condition) #foreign kernel32;

    INFINITE : u32 : 0xffffffff;
    WAIT_TIMEOUT :: 258;
    WAIT_OBJECT_0 :: 0;

    // INFINITE must never be reached by narrowing a finite duration.
    wait_handle :: (handle: W.HANDLE, milliseconds: s64) -> bool {
        if milliseconds < 0 return WaitForSingleObject(handle, INFINITE) == WAIT_OBJECT_0;
        while milliseconds >= INFINITE {
            result := WaitForSingleObject(handle, INFINITE - 1);
            if result != WAIT_TIMEOUT return result == WAIT_OBJECT_0;
            milliseconds -= INFINITE - 1;
        }
        return WaitForSingleObject(handle, xx milliseconds) == WAIT_OBJECT_0;
    }

    init_condition :: (condition: *Condition) -> bool {
        condition.* = .{}; // CONDITION_VARIABLE_INIT
        return true;
    }
    wake_one_native :: WakeConditionVariable;
    wake_all_native :: WakeAllConditionVariable;
} else {
    init_condition :: (condition: *Condition) -> bool {
        if #compile_time return true;
        return pthread_cond_init(condition, null) == 0;
    }
    wake_one_native :: pthread_cond_signal;
    wake_all_native :: pthread_cond_broadcast;

    #if OS == .MACOS {
        acquire_permit :: (state: *Native_Semaphore, deadline: *timespec) -> bool {
            if pthread_mutex_lock(*state.mutex) != 0 return false;
            defer pthread_mutex_unlock(*state.mutex);
            while !state.count {
                if deadline {
                    if pthread_cond_timedwait(*state.available, *state.mutex, deadline) != 0 return false;
                } else if pthread_cond_wait(*state.available, *state.mutex) != 0 return false;
            }
            state.count -= 1;
            return true;
        }

        dispatch_get_global_queue :: (identifier: s64, flags: u64) -> *void #foreign libc;
        dispatch_group_create :: () -> *void #foreign libc;
        dispatch_group_async_f :: (group: *void, queue: *void, argument: *void, proc: #type (arg: *void) #c_call) #foreign libc;
        dispatch_group_wait :: (group: *void, deadline: u64) -> s64 #foreign libc;

        reap :: (argument: *void) #c_call {
            thread := cast(*Thread) argument;
            thread.join_error = pthread_join(thread.handle, null);
        }

        // Darwin has no timed pthread_join. A callback returning does not
        // prove termination: TLS destructors may still block. Only bounded
        // joins need a reaper; don't occupy a dispatch worker while the
        // callback runs. Once enqueued, it owns the join across timeouts.
        join_darwin :: (thread: *Thread, milliseconds: s64) -> bool {
            if milliseconds < 0 && !thread.join_group return pthread_join(thread.handle, null) == 0;
            // Leave room for dispatch_time to add the current uptime.
            MAX_INTERVAL_MS :: 86_400_000;
            remaining := milliseconds;
            while true {
                interval := remaining;
                if interval > MAX_INTERVAL_MS interval = MAX_INTERVAL_MS;
                deadline := DISPATCH_TIME_FOREVER;
                if interval >= 0 deadline = dispatch_time(DISPATCH_TIME_NOW, interval * 1_000_000);
                if !thread.join_group {
                    if dispatch_semaphore_wait(thread.finished, deadline) != 0 {
                        if remaining <= interval return false;
                        remaining -= interval;
                        continue;
                    }
                    thread.join_group = dispatch_group_create();
                    if !thread.join_group {
                        dispatch_semaphore_signal(thread.finished);
                        return false;
                    }
                    dispatch_group_async_f(thread.join_group, dispatch_get_global_queue(0, 0), thread, reap);
                }
                if dispatch_group_wait(thread.join_group, deadline) == 0 break;
                if remaining <= interval return false;
                remaining -= interval;
            }
            dispatch_release(thread.join_group);
            thread.join_group = null;
            if thread.join_error != 0 {
                dispatch_semaphore_signal(thread.finished);
                return false;
            }
            return true;
        }
    }

    // CLOCK_REALTIME `nanoseconds` from now, which is what pthread and semaphore
    // timed waits take. Saturates instead of overflowing.
    realtime_deadline :: (seconds: s64, remainder: s64) -> timespec {
        now: timespec;
        clock_gettime(.CLOCK_REALTIME, *now);
        if seconds > S64_MAX - now.tv_sec - 1 return .{tv_sec = S64_MAX, tv_nsec = 999_999_999};
        now.tv_sec += seconds;
        now.tv_nsec += remainder;
        if now.tv_nsec >= 1_000_000_000 {
            now.tv_nsec -= 1_000_000_000;
            now.tv_sec += 1;
        }
        return now;
    }
}

// Thread pools, FIFO work delivery and ownership of the worker handles.
#scope_file
#import "Basic";
#if OS == .WINDOWS { W :: #import "Windows"; }
else { P :: #import "POSIX"; }

#scope_export
Thread_Continue_Status :: enum {
    CONTINUE;
    STOP;
}

Thread_Group_Proc :: #type (group: *Thread_Group, thread: *Thread, work: *void) -> Thread_Continue_Status;

Worker_Info :: struct {
    thread: Thread;
    worker_index: s32;
    thread_id: u64; // Published by the worker on Darwin and during #run.
}

// A pool of workers taking work from one FIFO queue.
//
// add_work queues a payload; a worker runs group_proc on it and moves it to the
// completed list, which get_completed_work drains. shutdown stops admission,
// lets the workers finish every queued payload, joins them, and keeps the
// completed list for a final get_completed_work. A worker whose group_proc
// returns STOP closes admission and exits; payloads no worker executed are
// retrieved with get_cancelled_work after shutdown.
//
// First init, reuse and destroy require quiescent callers. Keep the group,
// its worker settings and their libraries alive through shutdown. Allocators
// may be called on other threads: init retains its allocator through shutdown,
// add_work through delivery, successful reuse or destroy. Neither owns payloads.
// lifecycle_mutex guards both queues, state and handle ownership. Never hold
// it across thread creation, joins, allocator calls or a work callback.
Thread_Group :: struct {
    group_proc: Thread_Group_Proc;
    data: *void;
    name: string;
    logging: bool;
    enable_work_stealing: bool;

    // Each worker's starting context may be patched between init and start.
    worker_info: [] Worker_Info;
    #if OS != .MACOS {
        // Use the same image's TLS even if another library calls shutdown.
        worker_slot: #type () -> **Thread_Group #c_call;
    }

    initted: bool;
    started: bool;
    should_exit: bool;
    state: Thread_Group_State;
    shutdown_ok: bool;
    shutdown_waiters: u32;
    handles_owner: u64; // Only the starter or a single joiner owns the handles.

    worker_allocator: Allocator;
    lifecycle_mutex: Mutex;
    handles_available, work_available: Condition_Variable;
    pending: Work_Queue;
    completed: Work_Queue;
}

Thread_Group_State :: enum u8 {
    UNINITIALIZED;
    INITIALIZING;
    READY;
    RUNNING;
    SHUTTING_DOWN;
    STOPPED;
    DESTROYING;
}

// A successful reuse discards undelivered records. A failed one preserves them.
// Work stealing is accepted and ignored: workers already share one queue.
init :: (group: *Thread_Group, num_threads: s32, group_proc: Thread_Group_Proc, enable_work_stealing := false) -> bool {
    if !group || num_threads < 1 || !group_proc return false;
    created_lifecycle := !group.lifecycle_mutex.initted;
    if created_lifecycle {
        if !init(*group.lifecycle_mutex) || !init(*group.handles_available) || !init(*group.work_available) {
            destroy_lifecycle(group);
            return false;
        }
    }
    previous, reserved := reserve_idle(group, .INITIALIZING);
    if !reserved return false;

    owner := context.allocator;
    workers := NewArray(num_threads, Worker_Info, allocator = owner);
    ready := workers.data != null;
    for * workers {
        if !thread_init(*it.thread, worker_proc) { ready = false; break; }
        it.worker_index = xx it_index;
        it.thread.data = group;
        it.thread.worker_info = it;
    }
    if !ready {
        free_workers(workers, owner);
        lock(*group.lifecycle_mutex);
        group.state = previous;
        unlock(*group.lifecycle_mutex);
        if created_lifecycle destroy_lifecycle(group);
        return false;
    }

    discard_results(group);
    lock(*group.lifecycle_mutex);
    group.group_proc = group_proc;
    group.logging = true;
    group.enable_work_stealing = enable_work_stealing;
    group.should_exit = false;
    group.shutdown_ok = false;
    group.worker_info = workers;
    group.worker_allocator = owner;
    #if OS != .MACOS {
        if !#compile_time group.worker_slot = jai_runtime_thread_group_slot;
    }
    group.initted = true;
    group.state = .READY;
    unlock(*group.lifecycle_mutex);
    return true;
}

// After shutdown, release undelivered records and synchronization storage.
// Unlike shutdown this requires exclusive access and never waits for a worker.
destroy :: (group: *Thread_Group) -> bool {
    if !group return false;
    if !group.lifecycle_mutex.initted return true;
    _, reserved := reserve_idle(group, .DESTROYING);
    if !reserved return false;
    discard_results(group);
    destroy_lifecycle(group);
    group.* = .{};
    return true;
}

// True only when every worker started. After a partial launch the group is
// shutting down; shutdown joins the workers that did start.
start :: (group: *Thread_Group) -> bool {
    if !group || !group.lifecycle_mutex.initted return false;
    caller := caller_id();
    if !caller return false;
    lock(*group.lifecycle_mutex);
    if group.state != .READY { unlock(*group.lifecycle_mutex); return false; }
    group.state = .RUNNING;
    group.handles_owner = caller;
    unlock(*group.lifecycle_mutex);

    // Reserve all launches before the first worker can close admission.
    all_started := true;
    for * group.worker_info {
        if !thread_start(*it.thread) all_started = false;
    }
    lock(*group.lifecycle_mutex);
    group.started = all_started;
    if !all_started request_shutdown(group);
    release_handles(group);
    unlock(*group.lifecycle_mutex);
    return all_started;
}

add_work :: (group: *Thread_Group, work: *void, logging_name := "") -> bool {
    if !group || !group.lifecycle_mutex.initted return false;
    owner := context.allocator;
    node := New(Work_Node, initialized = false, allocator = owner);
    if !node return false;
    node.payload = work;
    node.allocator = owner;

    lock(*group.lifecycle_mutex);
    if group.state != .READY && group.state != .RUNNING {
        unlock(*group.lifecycle_mutex);
        free(node, owner);
        return false;
    }
    push(*group.pending, node);
    if group.state == .RUNNING wake(*group.work_available);
    unlock(*group.lifecycle_mutex);
    return true;
}

// A FIFO batch in temporary storage. If allocation fails, no items are taken.
// Returns empty during shutdown. Drain the final batch after the join.
get_completed_work :: (group: *Thread_Group) -> [] *void {
    return drain(group, false);
}

// After shutdown, drain the payloads no worker executed (e.g. shutdown before
// start). The same storage and retry rules apply as for get_completed_work.
get_cancelled_work :: (group: *Thread_Group) -> [] *void {
    return drain(group, true);
}

// A worker (including its thread-exit callbacks) or a recursive call from
// the launch/join owner only requests shutdown and returns false. Other
// callers wait for all joins and worker storage reclamation before success.
shutdown :: (group: *Thread_Group) -> bool {
    if !group || !group.lifecycle_mutex.initted return false;
    caller := caller_id();
    if !caller return false;
    lock(*group.lifecycle_mutex);
    defer unlock(*group.lifecycle_mutex);
    if group.state == .STOPPED return group.shutdown_ok;
    if !group.initted return false;
    request_shutdown(group);
    if group.handles_owner == caller || is_worker(group, caller) return false;
    if group.handles_owner {
        group.shutdown_waiters += 1;
        defer group.shutdown_waiters -= 1;
        while group.handles_owner {
            if !wait(*group.handles_available, *group.lifecycle_mutex) return false;
        }
        if group.state == .STOPPED return group.shutdown_ok;
    }
    group.handles_owner = caller;
    defer release_handles(group);
    workers := group.worker_info;
    unlock(*group.lifecycle_mutex);

    joined := true;
    workers_ok := true;
    for * workers {
        if it.thread.handle && !thread_is_done(*it.thread, -1) joined = false;
        else if it.thread.return_value != 0 workers_ok = false;
    }
    lock(*group.lifecycle_mutex);
    if !joined return false; // Preserve all storage for a later join attempt.
    group.worker_info = .{};
    unlock(*group.lifecycle_mutex);
    free_workers(workers, group.worker_allocator);
    lock(*group.lifecycle_mutex);
    group.worker_allocator = .{};
    #if OS != .MACOS { group.worker_slot = null; }
    group.initted = false;
    group.started = false;
    group.shutdown_ok = workers_ok;
    group.state = .STOPPED;
    return workers_ok;
}

#scope_file

// Reserve an idle group before calling allocators, which can reenter any
// operation. A woken joiner still owns the outcome until it retakes the lock.
reserve_idle :: (group: *Thread_Group, next: Thread_Group_State) -> Thread_Group_State, bool {
    lock(*group.lifecycle_mutex);
    defer unlock(*group.lifecycle_mutex);
    state := group.state;
    if group.shutdown_waiters || (state != .UNINITIALIZED && state != .STOPPED) return state, false;
    group.state = next;
    return state, true;
}

destroy_lifecycle :: (group: *Thread_Group) {
    destroy(*group.work_available);
    destroy(*group.handles_available);
    destroy(*group.lifecycle_mutex);
}

free_workers :: (workers: [] Worker_Info, owner: Allocator) {
    for * workers thread_deinit(*it.thread);
    free(workers.data, owner);
}

// The handle owner is live until release_handles; its ID need only be unique
// among live threads. During #run the target OS is not necessarily the host.
caller_id :: () -> u64 {
    if #compile_time return run_thread_caller();
    #if OS == .WINDOWS { return W.GetCurrentThreadId(); }
    else #if OS == .MACOS {
        id: u64;
        if P.pthread_threadid_np(null, *id) != 0 return 0;
        return id;
    } else { return P.pthread_self(); }
}

#if OS != .MACOS {
    jai_runtime_thread_group_slot :: () -> **Thread_Group #c_call #foreign;
}

// Never trust the caller's replaceable Context or inspect a handle racing
// with join. Darwin may destroy image TLS before the last pthread destructor;
// its kernel IDs and the VM's host IDs, unlike pthread_t, aren't recycled.
is_worker :: (group: *Thread_Group, caller: u64) -> bool {
    #if OS != .MACOS {
        if !#compile_time return group.worker_slot().* == group;
    }
    for * group.worker_info if it.thread_id == caller return true;
    return false;
}

worker_proc :: (thread: *Thread) -> s64 {
    group := cast(*Thread_Group) thread.data;
    lock(*group.lifecycle_mutex);
    defer unlock(*group.lifecycle_mutex);
    if #compile_time || OS == .MACOS {
        id := caller_id();
        if !id { request_shutdown(group); return -1; }
        thread.worker_info.thread_id = id;
    } else #if OS != .MACOS {
        group.worker_slot().* = group;
    }

    while true {
        while !group.pending.count && !group.should_exit {
            if !wait(*group.work_available, *group.lifecycle_mutex) {
                request_shutdown(group);
                return -1;
            }
        }
        node := pop(*group.pending);
        if !node return 0;
        unlock(*group.lifecycle_mutex);
        status := group.group_proc(group, thread, node.payload);
        lock(*group.lifecycle_mutex);
        push(*group.completed, node);
        if status == .STOP { request_shutdown(group); return 0; }
    }
}

// Caller holds lifecycle_mutex.
request_shutdown :: (group: *Thread_Group) {
    if group.state == .SHUTTING_DOWN return;
    group.state = .SHUTTING_DOWN;
    group.should_exit = true;
    wake_all(*group.work_available);
}

release_handles :: (group: *Thread_Group) {
    group.handles_owner = 0;
    if group.shutdown_waiters wake_all(*group.handles_available);
}

// The queue node reserved when work is admitted carries it through to
// completion, so a finished payload is always delivered.
Work_Node :: struct {
    payload: *void;
    next: *Work_Node;
    allocator: Allocator;
}

Work_Queue :: struct {
    head: *Work_Node;
    tail: *Work_Node;
    count: s64;
}

push :: (queue: *Work_Queue, node: *Work_Node) {
    node.next = null;
    if queue.tail queue.tail.next = node;
    else          queue.head = node;
    queue.tail = node;
    queue.count += 1;
}

pop :: (queue: *Work_Queue) -> *Work_Node {
    node := queue.head;
    if !node return null;
    queue.head = node.next;
    if !queue.head queue.tail = null;
    queue.count -= 1;
    return node;
}

// Inspect the count, never a borrowed node, across talloc. Its overflow
// provider may itself drain the queue. Pick up only the reserved FIFO prefix
// if workers appended more; the usual whole-list transfer is constant time.
drain :: (group: *Thread_Group, $cancelled: bool) -> [] *void {
    if !group || !group.lifecycle_mutex.initted return .{};
    queue := ifx cancelled then *group.pending else *group.completed;
    lock(*group.lifecycle_mutex);
    count := available(group, queue, cancelled);
    unlock(*group.lifecycle_mutex);
    if !count return .{};

    result: [] *void;
    result.data = cast(**void) talloc(count * size_of(*void));
    if !result.data return .{};
    lock(*group.lifecycle_mutex);
    result.count = min(count, available(group, queue, cancelled));
    if !result.count { unlock(*group.lifecycle_mutex); return .{}; }
    node := queue.head;
    if result.count == queue.count {
        queue.* = .{};
    } else {
        rest := node;
        for 1..result.count rest = rest.next;
        queue.head = rest;
        queue.count -= result.count;
    }
    unlock(*group.lifecycle_mutex);

    for * result {
        it.* = node.payload;
        next := node.next;
        free(node, node.allocator);
        node = next;
    }
    return result;
}

available :: (group: *Thread_Group, queue: *Work_Queue, $cancelled: bool) -> s64 {
    if group.state == .STOPPED return queue.count;
    #if !cancelled {
        if group.state == .RUNNING return queue.count;
    }
    return 0;
}

// The group is reserved for initialization or destruction; no reader can
// take the lists or mistake a record being released for a pending payload.
discard_results :: (group: *Thread_Group) {
    free_list(group.completed.head);
    group.completed = .{};
    free_list(group.pending.head);
    group.pending = .{};
}

free_list :: (node: *Work_Node) {
    while node {
        next := node.next;
        free(node, node.allocator);
        node = next;
    }
}

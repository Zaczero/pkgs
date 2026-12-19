// Run under an external watchdog: an accidental blocking poll or self-join
// must fail even when the blocked thread is the test driver itself.
#import "Basic";
#import "Thread";
#add_context test_marker: s64;

require :: (ok: bool, loc := #caller_location) {
    if ok return;
    print("Thread check failed at line %\n", loc.line_number);
    exit(1);
}

entered, gate: Semaphore;

worker :: (thread: *Thread) -> s64 {
    require(context.thread_index == thread.index && context.test_marker == 17);
    require(context.temporary_storage == thread.data);
    require(talloc(32768) != null);
    require(signal(*entered));
    require(wait_for(*gate));
    if !#compile_time register_exit(thread);
    return -4294967301;
}

#if OS == .MACOS {
    D :: #import "Darwin";
    key: D.pthread_key_t;
    exiting, resume_exit: D.dispatch_semaphore_t;

    destructor :: (arg: *void) #c_call {
        D.dispatch_semaphore_signal(exiting);
        D.dispatch_semaphore_wait(resume_exit, D.DISPATCH_TIME_FOREVER);
    }

    install_destructor :: (thread: *Thread) -> s64 {
        require(D.pthread_setspecific(key, thread) == 0);
        return 81;
    }

    check_native_exit :: () {
        exiting = D.dispatch_semaphore_create(0);
        resume_exit = D.dispatch_semaphore_create(0);
        require(exiting != null && resume_exit != null);
        require(D.pthread_key_create(*key, destructor) == 0);
        thread: Thread;
        require(thread_init(*thread, install_destructor) && thread_start(*thread));
        require(D.dispatch_semaphore_wait(exiting, D.dispatch_time(0, 5_000_000_000)) == 0);
        // The procedure has returned but the pthread is still executing.
        require(!thread_is_done(*thread, 40) && !thread_is_done(*thread));
        D.dispatch_semaphore_signal(resume_exit);
        require(thread_is_done(*thread, 5000) && thread.return_value == 81);
        thread_deinit(*thread);
        require(D.pthread_key_delete(key) == 0);
        D.dispatch_release(exiting);
        D.dispatch_release(resume_exit);
    }
}

pool: Thread_Group;
joining: Semaphore;

// Providers may call back into the owner during acquisition and release.
Storage_Probe :: struct {
    thread: Thread;
    frees: int;
    owner: *Temporary_Storage;
    fail_init: bool;
}

track_storage :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    probe := cast(*Storage_Probe) data;
    thread := *probe.thread;
    if mode == .ALLOCATE && !thread.proc {
        index := thread.index;
        require(!thread_init(thread, late_storage_work, 0) && !thread_start(thread));
        thread_deinit(thread);
        require(thread.index == index && thread.data == probe);
        if probe.fail_init return null;
    } else if mode == .FREE {
        require(context.temporary_storage == probe.owner && !thread.handle);
        require(!thread_is_done(thread) && !thread_start(thread));
        thread_deinit(thread);
        require(thread.proc != null);
        probe.frees += 1;
    }
    backing := context.default_allocator;
    return backing.proc(mode, size, old_size, old_memory, backing.data);
}

late_storage_work :: (thread: *Thread) -> s64 {
    require(talloc(32768) != null);
    if !#compile_time register_exit(thread);
    return 41;
}

check_late_storage_join :: () {
    sizes: [2] s32 = .[0, 16384];
    for sizes {
        p: Storage_Probe;
        p.owner = context.temporary_storage;
        thread := *p.thread;
        thread.data = *p;
        provider := Allocator.{track_storage, *p};
        {
            push_allocator(provider);
            if it != 0 {
                p.fail_init = true;
                require(!thread_init(thread, late_storage_work, it));
                p.fail_init = false;
            }
            require(thread_init(thread, late_storage_work, it));
        }
        // Pre-start overflow belongs to the embedded arena even with no base.
        embedded := *thread.starting_temporary_storage;
        Temporary_Storage_Layout.view(embedded).overflow_allocator = provider;
        push_context thread.starting_context { require(talloc(32768) != null); }
        Temporary_Storage_Layout.view(embedded).overflow_allocator = .{};
        require(thread_start(thread));
        thread_deinit(thread); // The only join.
        expected := ifx it == 0 then 1 else 2;
        if !#compile_time expected += 1;
        require(p.frees == expected && !thread.proc);
    }
}

// Reenter after the work callback has returned, while both external callers
// still need this worker to terminate. A pthread destructor can be rearmed.
#if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    FlsAlloc :: (callback: #type (data: *void) #c_call) -> u32 #foreign kernel32;
    FlsSetValue :: (key: u32, data: *void) -> s32 #foreign kernel32;
    FlsFree :: (key: u32) -> s32 #foreign kernel32;
    exit_key: u32;
} else {
    P :: #import "POSIX";
    exit_key: P.pthread_key_t;
    rearmed := false;
}

register_exit :: (thread: *Thread) {
    #if OS == .WINDOWS require(FlsSetValue(exit_key, thread) != 0);
    else require(P.pthread_setspecific(exit_key, thread) == 0);
}

worker_exit :: (data: *void) #c_call {
    thread := cast(*Thread) data;
    push_context thread.starting_context {
        if !thread.worker_info {
            entry := thread.temporary_storage_mark;
            current := get_temporary_storage_mark();
            require(current.top_overflow_page == entry.top_overflow_page);
            require(current.current_page_bytes_occupied == entry.current_page_bytes_occupied);
            require(current.total_bytes_occupied == entry.total_bytes_occupied);
            if context.temporary_storage != *thread.starting_temporary_storage {
                require(talloc(32) != null); // Borrowed, fits on the prefix page.
            } else {
                arena := Temporary_Storage_Layout.view(context.temporary_storage);
                arena.overflow_allocator = .{track_storage, thread.data};
                require(talloc(32768) != null);
            }
            return;
        }
        #if OS != .WINDOWS {
            if !rearmed {
                rearmed = true;
                require(P.pthread_setspecific(exit_key, thread) == 0);
                return;
            }
        }
        require(!shutdown(*pool));
        require(signal(*entered) && wait_for(*gate));
    }
}

stop :: (group: *Thread_Group, thread: *Thread, work: *void) -> Thread_Continue_Status {
    if !#compile_time register_exit(thread);
    require(!shutdown(group)); // Worker can request shutdown, never join itself.
    require(signal(*entered) && wait_for(*gate));
    return .STOP;
}
join :: (thread: *Thread) -> s64 {
    require(talloc(32768) != null); // Overflow a thread-owned initial arena.
    require(signal(*joining));
    require(shutdown(*pool));
    return 23;
}

main :: () {
    require(!init(*gate, -1) && init(*gate, 1));
    require(!wait_for(*gate, milliseconds_to_apollo(-1)));
    require(wait_for(*gate, milliseconds_to_apollo(0)));
    before := get_time();
    require(!wait_for(*gate, milliseconds_to_apollo(60)));
    require(get_time() - before > 0.025);
    destroy(*gate); // Consumed initial count need not be returned.
    require(!gate.initted && !signal(*gate));
    require(init(*entered) && init(*gate));

    if !#compile_time {
        #if OS == .MACOS { check_native_exit(); }
        #if OS == .WINDOWS {
            exit_key = FlsAlloc(worker_exit);
            require(exit_key != 0xffff_ffff);
        } else require(P.pthread_key_create(*exit_key, worker_exit) == 0);
    }

    check_late_storage_join();
    storage: Temporary_Storage;
    thread: Thread;
    require(thread_init(*thread, worker, starting_temporary_storage = *storage));
    thread.starting_context.test_marker = 17;
    thread.data = *storage;
    // Change the borrowed prefix between starts; join restores each start,
    // not the mark at init or at the end of the preceding run.
    for 0..1 {
        prefix: *u8;
        push_context thread.starting_context {
            prefix = cast(*u8) talloc(64);
            require(prefix != null);
            prefix[0] = 29;
        }
        require(thread_start(*thread));
        require(wait_for(*entered, seconds_to_apollo(5)));
        require(!thread_is_done(*thread) && !thread_start(*thread));
        before = get_time();
        require(!thread_is_done(*thread, 60));
        require(get_time() - before > 0.025);
        require(signal(*gate));
        require(thread_is_done(*thread, 5000) && thread_is_done(*thread));
        require(thread.return_value == -4294967301 && !thread.handle && !thread.started);
        require(prefix[0] == 29 && get_temporary_storage_mark_for(*storage).total_bytes_occupied == (it + 1) * 64);
        require(context.test_marker == 0);
    }
    push_context thread.starting_context { deinit_temporary_storage(); }
    thread_deinit(*thread);
    require(!thread_start(*thread));
    require(init(*joining));
    require(init(*pool, 1, stop));
    require(add_work(*pool, *entered) && add_work(*pool, *gate) && start(*pool));
    require(wait_for(*entered) && !add_work(*pool, *thread));
    others: [2] Thread;
    for * others {
        require(thread_init(it, join));
        owned := it.starting_context.temporary_storage;
        require(owned.original_data == owned.data && owned.original_size == owned.size);
        require(thread_start(it));
    }
    require(wait_for(*joining) && wait_for(*joining));
    for * others require(!thread_is_done(it, 30));
    require(signal(*gate));
    if !#compile_time {
        require(wait_for(*entered, seconds_to_apollo(5)));
        for * others require(!thread_is_done(it));
        require(signal(*gate));
    }
    for * others {
        require(thread_is_done(it, 5000) && it.return_value == 23);
        owned := cast(*Temporary_Storage_Paged_Alloc) it.starting_context.temporary_storage;
        require(!owned.overflow_pages && owned.total_bytes_occupied == 0);
        thread_deinit(it);
    }
    done := get_completed_work(*pool);
    skipped := get_cancelled_work(*pool);
    require(done.count == 1 && done[0] == *entered);
    require(skipped.count == 1 && skipped[0] == *gate);
    if !#compile_time {
        #if OS == .WINDOWS require(FlsFree(exit_key) != 0);
        else require(P.pthread_key_delete(exit_key) == 0);
    }
    require(init(*pool, 2, stop) && start(*pool) && shutdown(*pool));
    require(destroy(*pool));
    destroy(*joining);
    destroy(*entered);
    destroy(*gate);
    check_allocator_reentry();
}

// Exercise the allocator boundary through one Thread_Group and one provider.
Group_Allocator_Hook :: enum { NONE; INIT; RELEASE; RESERVE; }
Group_Allocator_Probe :: struct {
    group: Thread_Group;
    jobs: [3] int;
    backing: Allocator;
    hook: Group_Allocator_Hook;
    before_failure, released: int;
}

allocator_work :: (group: *Thread_Group, thread: *Thread, work: *void) -> Thread_Continue_Status {
    if (cast(*int) work).* == 2 return .STOP;
    return .CONTINUE;
}

reenter_group_allocator :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    p := cast(*Group_Allocator_Probe) data;
    if mode == .FREE && old_memory p.released += 1;
    if mode == .ALLOCATE && p.hook == .INIT && p.before_failure > 0 {
        p.before_failure -= 1;
    } else if mode == .ALLOCATE && p.hook == .INIT {
        p.hook = .NONE;
        push_allocator(p.backing);
        require(!init(*p.group, 1, allocator_work));
        return null;
    }
    if mode == .FREE && p.hook == .RELEASE {
        p.hook = .NONE;
        require(!shutdown(*p.group));
    }
    if mode == .ALLOCATE && p.hook == .RESERVE {
        p.hook = .NONE;
        // Drain the cancelled job with independent scratch while the outer
        // completion read is trying to reserve space. Then refuse that read.
        scratch: Temporary_Storage;
        bytes: [64] u8;
        set_initial_data(*scratch, bytes.count, bytes.data);
        nested := context;
        nested.temporary_storage = *scratch;
        push_context nested {
            defer deinit_temporary_storage();
            skipped := get_cancelled_work(*p.group);
            require(skipped.count == 1 && skipped[0] == *p.jobs[2]);
        }
        return null;
    }
    return p.backing.proc(mode, size, old_size, old_memory, p.backing.data);
}

// Fail the worker array or either arena; every earlier allocation must go.
fail_init :: (p: *Group_Allocator_Probe, after: int) {
    p.hook = .INIT;
    p.before_failure = after;
    p.released = 0;
    require(!init(*p.group, 2, allocator_work) && p.hook == .NONE);
    require(p.released == after);
}

check_allocator_reentry :: () {
    p: Group_Allocator_Probe;
    for * p.jobs it.* = it_index + 1;
    p.backing = context.default_allocator;
    {
        push_allocator(reenter_group_allocator, *p);
        for 0..2 {
            fail_init(*p, it);
            require(!p.group.lifecycle_mutex.initted);
            require(!p.group.handles_available.initted && !p.group.work_available.initted);
        }
        require(init(*p.group, 1, allocator_work));
    }
    // Only storage allocated during init uses the probe on this path.
    for * p.jobs require(add_work(*p.group, it));
    p.hook = .RELEASE;
    require(start(*p.group));
    require(shutdown(*p.group) && p.hook == .NONE);

    // Failed reuse must preserve synchronization and both result queues.
    {
        push_allocator(reenter_group_allocator, *p);
        fail_init(*p, 2);
        require(p.group.lifecycle_mutex.initted && shutdown(*p.group));
    }
    empty: Temporary_Storage;
    Temporary_Storage_Layout.view(*empty).overflow_allocator = .{reenter_group_allocator, *p};
    reserving := context;
    reserving.temporary_storage = *empty;
    p.hook = .RESERVE;
    push_context reserving {
        defer deinit_temporary_storage();
        require(get_completed_work(*p.group).count == 0 && p.hook == .NONE);
    }
    auto_release_temp();
    done := get_completed_work(*p.group);
    require(done.count == 2 && done[0] == *p.jobs[0] && done[1] == *p.jobs[1]);
    require(get_completed_work(*p.group).count == 0 && get_cancelled_work(*p.group).count == 0);
    require(destroy(*p.group));
}

#scope_export;

init :: () {
    if #compile_time return;

    #if OS == .LINUX || OS == .MACOS || OS == .WINDOWS {
        initialize_crash_handlers();
    }
}

// A worker inherits process-wide dispositions, not its parent's signal stack.
// Joining the runtime must not enable an otherwise disabled process policy.
init_worker_if_enabled :: () {
    if #compile_time return;
    #if OS == .LINUX || OS == .MACOS || OS == .WINDOWS {
        if Atomics.atomic_read(*handlers_enabled) != 0 install_thread_stack();
    }
}

#scope_file;

#if OS == .LINUX || OS == .MACOS || OS == .WINDOWS {
    Atomics :: #import "Atomics";
    handlers_enabled: s32;
    Trace :: #import,file "../Runtime_Support/trace.jai";
}

#if OS == .LINUX || OS == .MACOS {
    POSIX :: #import "POSIX";
    #if OS == .MACOS {
        crash_handler_init_control: POSIX.pthread_once_t = POSIX.PTHREAD_ONCE_INIT;
        STACK_BYTES :: POSIX.SIGSTKSZ;
    } else {
        crash_handler_init_control: POSIX.pthread_once_t;
    }
    stack_key: POSIX.pthread_key_t;
    key_ready: bool;
}

#if OS == .LINUX {
    ALTERNATE_STACK_SIZE :: 65536;
    // A downward-growing alternate stack carries its own thread's bounds at
    // the low end. Linux supplies uc_stack on entry; neither pthread queries
    // nor a mutable process-wide list are safe in the signal handler.
    Stack_Bounds :: struct {
        owner: *void;
        low: u64;
        size: u64;
    }
    #if __runtime_support_stack_bounds {
        STACK_BYTES :: ALTERNATE_STACK_SIZE + size_of(Stack_Bounds);
    } else {
        STACK_BYTES :: ALTERNATE_STACK_SIZE;
    }

    pthread_getattr_np :: (thread: POSIX.pthread_t, attr: *POSIX.pthread_attr_t) -> s32 #foreign POSIX.libc;
    pthread_attr_getstack :: (attr: *POSIX.pthread_attr_t, base: **void, size: *u64) -> s32 #foreign POSIX.libc;

    record_stack_bounds :: (storage: *void) #no_context {
        bounds := cast(*Stack_Bounds) storage;
        bounds.owner = null;
        attr: POSIX.pthread_attr_t;
        if pthread_getattr_np(POSIX.pthread_self(), *attr) != 0 return;
        defer POSIX.pthread_attr_destroy(*attr);
        base: *void;
        size: u64;
        if pthread_attr_getstack(*attr, *base, *size) != 0 return;
        bounds.low = cast(u64) base;
        bounds.size = size;
        bounds.owner = storage;
    }
}

#if OS == .LINUX || OS == .MACOS {
    initialize_crash_handlers :: () #no_context {
        POSIX.pthread_once(*crash_handler_init_control, install_crash_handlers);
        install_thread_stack();
    }

    install_thread_stack :: () #no_context {
        current: POSIX.stack_t;
        if !key_ready || POSIX.sigaltstack(null, *current) != 0 return;
        if (current.ss_flags & POSIX.SS_DISABLE) == 0 return; // respect an existing host stack
        stack: POSIX.stack_t;
        stack.ss_sp = POSIX.malloc(STACK_BYTES);
        if stack.ss_sp == null return;
        stack.ss_size = STACK_BYTES;
        if POSIX.pthread_getspecific(stack_key) != null { POSIX.free(stack.ss_sp); return; }
        if POSIX.pthread_setspecific(stack_key, stack.ss_sp) != 0 {
            POSIX.free(stack.ss_sp);
            return;
        }
        #if __runtime_support_stack_bounds { record_stack_bounds(stack.ss_sp); }
        // If registration fails the destructor still owns the unused storage.
        POSIX.sigaltstack(*stack, null);
    }

    release_thread_stack :: (storage: *void) #c_call {
        current: POSIX.stack_t;
        if POSIX.sigaltstack(null, *current) != 0 return;
        if current.ss_sp == storage && (current.ss_flags & POSIX.SS_DISABLE) == 0 {
            disabled: POSIX.stack_t;
            disabled.ss_flags = POSIX.SS_DISABLE;
            if POSIX.sigaltstack(*disabled, null) != 0 return;
        }
        POSIX.free(storage);
    }

    install_crash_handlers :: () #c_call {
        key_ready = POSIX.pthread_key_create(*stack_key, release_thread_stack) == 0;
        action: POSIX.sigaction_t;
        action.sa_sigaction = handle_signal;
        action.sa_flags = POSIX.SA_SIGINFO | POSIX.SA_ONSTACK | POSIX.SA_RESTART;
        #if OS == .MACOS {
            // Darwin sigfillset is a macro over its scalar sigset_t.
            action.sa_mask = 0xffff_ffff;
        } else {
            POSIX.sigfillset(*action.sa_mask);
        }

        // sigaction copies the action and retains this executable code pointer.
        signals: [6] s32 = .[
            POSIX.SIGSEGV,
            POSIX.SIGBUS,
            POSIX.SIGILL,
            POSIX.SIGFPE,
            POSIX.SIGABRT,
            POSIX.SIGTRAP,
        ];
        for signals POSIX.sigaction(it, *action, null);
        Atomics.atomic_write(*handlers_enabled,cast(s32)1);
    }

    handle_signal :: (signal: s32, info: *POSIX.siginfo_t, machine: *void) #c_call #no_context {
        // Restore the native disposition before touching any program data.
        default_action: POSIX.sigaction_t;
        if POSIX.sigaction(signal, *default_action, null) != 0 {
            POSIX._exit(128 + signal);
        }
        if !__runtime_support_disable_stack_trace {
            ctx := Trace.jai_runtime_current_context();
            // An assertion already ran the program's reporting callback.
            if signal != POSIX.SIGTRAP || !ctx || !ctx.handling_assertion_failure {
                report_signal(signal, info, machine);
                if ctx Trace.trace(ctx.stack_trace, "", 0);
            }
        }
        // Delivery after return preserves the signal status and core dump.
        if POSIX.raise(signal) != 0 POSIX._exit(128 + signal);
    }
}

#if OS == .LINUX {
    report_stack_overflow :: (machine: *void, address: u64) -> bool #no_context #no_aoc {
        // Linux x86-64 ucontext_t: uc_stack follows flags and link.
        words := cast(*u64) machine;
        stack := cast(*POSIX.stack_t) (words + 2);
        if !stack.ss_sp || stack.ss_size != STACK_BYTES return false;
        bounds := cast(*Stack_Bounds) stack.ss_sp;
        if bounds.owner != stack.ss_sp return false;
        // A probe, push or red-zone access can be the first failing touch.
        // Require both an exhausted SP and a fault in the guard page.
        sp := words[5 + 15];
        low := bounds.low;
        if address < low - 4096 || address >= low return false;
        if sp < low - 4096 || sp > low + 4096 return false;
        Trace.text("stack overflow (SIGSEGV; stack limit ");
        Trace.number(bounds.size, 10);
        Trace.text(" bytes)\n");
        return true;
    }

    report_signal :: (signal: s32, info: *POSIX.siginfo_t, machine: *void) #no_context {
        // Plain text even on terminals: getenv is not signal-safe.
        Trace.text("runtime crash: ");
        code := info.si_code;
        if signal == POSIX.SIGSEGV {
            #if __runtime_support_stack_bounds {
                if machine && (code == POSIX.SEGV_MAPERR || code == POSIX.SEGV_ACCERR) {
                    if report_stack_overflow(machine, cast(u64) info.si_addr) return;
                }
            }
            Trace.text("segmentation fault (SIGSEGV");
            if code == POSIX.SEGV_MAPERR Trace.text(": address not mapped");
            else if code == POSIX.SEGV_ACCERR Trace.text(": permission denied");
            else if code == POSIX.SEGV_PKUERR Trace.text(": protection key violation");
        } else if signal == POSIX.SIGBUS {
            Trace.text("bus error (SIGBUS");
            if code == POSIX.BUS_ADRALN Trace.text(": misaligned address");
            else if code == POSIX.BUS_ADRERR Trace.text(": invalid physical address");
            else if code == POSIX.BUS_OBJERR Trace.text(": object error");
        } else if signal == POSIX.SIGFPE {
            Trace.text("arithmetic fault (SIGFPE");
            if code == POSIX.FPE_INTDIV Trace.text(": integer division by zero");
            else if code == POSIX.FPE_INTOVF Trace.text(": integer overflow");
            else if code == POSIX.FPE_FLTDIV Trace.text(": floating-point division by zero");
            else if code == POSIX.FPE_FLTOVF Trace.text(": floating-point overflow");
            else if code == POSIX.FPE_FLTINV Trace.text(": invalid floating-point operation");
        } else if signal == POSIX.SIGILL {
            Trace.text("illegal instruction (SIGILL");
            if code == POSIX.ILL_ILLOPC Trace.text(": invalid opcode");
            else if code == POSIX.ILL_PRVOPC Trace.text(": privileged instruction");
        } else if signal == POSIX.SIGTRAP {
            Trace.text("breakpoint or trace trap (SIGTRAP");
        } else Trace.text("program aborted (SIGABRT");
        Trace.text(")");

        // For raise/kill the union holds sender information, not an address.
        // SI_KERNEL can also describe a noncanonical address with no si_addr.
        if (signal == POSIX.SIGSEGV || signal == POSIX.SIGBUS) && code > 0 && code < POSIX.SI_KERNEL {
            address := cast(u64) info.si_addr;
            Trace.text(" at 0x");
            Trace.number(address, 16);
            if machine access_kind(machine, address);
            if address < 4096 Trace.text("; possible null pointer");
        }
        Trace.text("\n");
    }

    // Linux x86-64 ucontext_t: five words before mcontext.gregs.
    // Only the page-fault trap supplies access bits in REG_ERR.
    access_kind :: (machine: *void, address: u64) #no_context #no_aoc {
        #if CPU == .X64 {
            regs := cast(*u64) machine + 5;
            if regs[20] != 14 return;
            error := regs[19];
            if error & 16 Trace.text(" (execute)");
            else if error & 2 Trace.text(" (write)");
            else Trace.text(" (read)");
            sp := regs[15];
            if address >= sp - 4096 && address <= sp + 4096 Trace.text("; possible stack overflow");
        }
    }
}

#if OS == .MACOS {
    // XNU sys/signal.h: only decode documented address-bearing codes;
    // in particular a user-sent signal need not supply a fault address.
    report_signal :: (signal: s32, info: *POSIX.siginfo_t, machine: *void) #no_context {
        SEGV_MAPERR :: 1;
        SEGV_ACCERR :: 2;
        BUS_ADRALN :: 1;
        Trace.text("runtime crash: ");
        code := info.si_code;
        address_known := false;
        if signal == POSIX.SIGSEGV {
            Trace.text("segmentation fault (SIGSEGV");
            if code == SEGV_MAPERR Trace.text(": address not mapped");
            if code == SEGV_ACCERR Trace.text(": permission denied");
            address_known = code == SEGV_MAPERR || code == SEGV_ACCERR;
        } else if signal == POSIX.SIGBUS {
            Trace.text("bus error (SIGBUS");
            address_known = code == BUS_ADRALN;
        } else if signal == POSIX.SIGFPE Trace.text("arithmetic fault (SIGFPE");
        else if signal == POSIX.SIGILL Trace.text("illegal instruction (SIGILL");
        else if signal == POSIX.SIGTRAP Trace.text("breakpoint or trace trap (SIGTRAP");
        else Trace.text("program aborted (SIGABRT");
        Trace.text(")");
        if address_known {
            Trace.text(" at 0x");
            Trace.number(cast(u64) info.si_addr, 16);
        }
        Trace.text("\n");
    }
}

#if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    INIT_ONCE :: struct { Ptr: *void; }
    InitOnceExecuteOnce :: (once: *INIT_ONCE,
        initialize: #type (control: *INIT_ONCE, data: *void, output: **void) -> s32 #c_call #no_context,
        param: *void, result: **void) -> s32 #foreign kernel32;
    SetThreadStackGuarantee :: (bytes: *u32) -> s32 #foreign kernel32;
    GetLastError :: () -> u32 #foreign kernel32;
    SetLastError :: (error: u32) #foreign kernel32;

    EXCEPTION_RECORD :: struct {
        ExceptionCode: u32;
        ExceptionFlags: u32;
        ExceptionRecord: *EXCEPTION_RECORD;
        ExceptionAddress: *void;
        NumberParameters: u32;
        ExceptionInformation: [15] u64;
    }
    #assert size_of(EXCEPTION_RECORD) == 152;
    EXCEPTION_POINTERS :: struct {
        ExceptionRecord: *EXCEPTION_RECORD;
        ContextRecord: *void;
    }
    Exception_Filter :: #type (exception: *EXCEPTION_POINTERS) -> s32 #c_call #no_context;
    SetUnhandledExceptionFilter :: (filter: Exception_Filter) -> Exception_Filter #foreign kernel32;
    crash_handler_init_control: INIT_ONCE;
    previous_filter: Exception_Filter;

    initialize_crash_handlers :: () #no_context {
        if InitOnceExecuteOnce(*crash_handler_init_control, install_crash_handlers, null, null) {
            install_thread_stack();
        } else {
            error := GetLastError();
            Trace.text("Runtime_Support_Crash_Handler: InitOnceExecuteOnce failed: ");
            Trace.number(error);
            Trace.text("\n");
            SetLastError(error);
        }
    }

    install_thread_stack :: () #no_context {
        // Request space for reporting an overflow, never shrink a host's guarantee.
        bytes: u32 = 65536;
        if !SetThreadStackGuarantee(*bytes) {
            error := GetLastError();
            Trace.text("Runtime_Support_Crash_Handler: SetThreadStackGuarantee failed: ");
            Trace.number(error);
            Trace.text("\n");
            SetLastError(error);
        }
    }

    install_crash_handlers :: (once: *INIT_ONCE, param: *void, result: **void) -> s32 #c_call #no_context {
        previous_filter = SetUnhandledExceptionFilter(handle_exception);
        Atomics.atomic_write(*handlers_enabled, cast(s32) 1);
        return 1;
    }

    // Only last-chance exceptions. Leave handled exceptions alone, and
    // preserve the host filter's disposition and the native exit status.
    handle_exception :: (exception: *EXCEPTION_POINTERS) -> s32 #c_call #no_context {
        EXCEPTION_CONTINUE_SEARCH :: 0;
        EXCEPTION_BREAKPOINT :: 0x80000003;
        if !Atomics.atomic_read(*handlers_enabled) return EXCEPTION_CONTINUE_SEARCH;
        error := GetLastError();
        if !__runtime_support_disable_stack_trace {
            record := exception.ExceptionRecord;
            ctx := Trace.jai_runtime_current_context();
            if record.ExceptionCode != EXCEPTION_BREAKPOINT || !ctx || !ctx.handling_assertion_failure {
                report_exception(record);
                if ctx Trace.trace(ctx.stack_trace, "", 0);
            }
        }
        SetLastError(error);
        if previous_filter return previous_filter(exception);
        return EXCEPTION_CONTINUE_SEARCH;
    }

    report_exception :: (record: *EXCEPTION_RECORD) #no_context #no_abc {
        EXCEPTION_ACCESS_VIOLATION :: 0xc0000005;
        EXCEPTION_STACK_OVERFLOW :: 0xc00000fd;
        EXCEPTION_INT_DIVIDE_BY_ZERO :: 0xc0000094;
        EXCEPTION_ILLEGAL_INSTRUCTION :: 0xc000001d;
        code := record.ExceptionCode;
        Trace.text("runtime crash: Windows exception 0x");
        Trace.number(code, 16);
        if code == EXCEPTION_ACCESS_VIOLATION {
            Trace.text(" (access violation)");
            if record.NumberParameters >= 2 {
                operation := record.ExceptionInformation[0];
                if operation == 0 Trace.text(" read");
                else if operation == 1 Trace.text(" write");
                else if operation == 8 Trace.text(" execute");
                Trace.text(" at 0x");
                Trace.number(record.ExceptionInformation[1], 16);
            }
        } else if code == EXCEPTION_STACK_OVERFLOW Trace.text(" (stack overflow)");
        else if code == EXCEPTION_INT_DIVIDE_BY_ZERO Trace.text(" (integer division by zero)");
        else if code == EXCEPTION_ILLEGAL_INSTRUCTION Trace.text(" (illegal instruction)");
        Trace.text("; instruction 0x");
        Trace.number(cast(u64) record.ExceptionAddress, 16);
        Trace.text("\n");
    }
}

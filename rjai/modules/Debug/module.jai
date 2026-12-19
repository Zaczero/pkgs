#scope_file;

Runtime :: #import "Runtime_Support";

#if OS == .LINUX {
    File :: #import "File";
    Basic :: #import "Basic";
} else #if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    IsDebuggerPresent :: () -> s32 #foreign kernel32;
} else #if OS == .MACOS {
    libSystem :: #system_library "System";
    getpid :: () -> s32 #foreign libSystem;
    sysctl :: (name: *s32, count: u32, value: *void, length: *u64,
        replacement: *void, size: u64) -> s32 #foreign libSystem;
}
#if OS != .WASM {
    Crash_Handler :: #import "Runtime_Support_Crash_Handler";
}

#scope_export;

// Explicit setup uses the native crash provider independently of backtrace_on_crash.
init :: () {
    if #compile_time return;

    #if OS != .WASM {
        Crash_Handler.init();
    }
}

// Callers attach externally; this compatibility hook does not launch a debugger.
attach_to_debugger :: () {}
breakpoint :: () #no_context { Runtime.debug_break(); }

is_debugger_present :: () -> bool {
    #if OS == .LINUX {
        text, ok := File.read_entire_file("/proc/self/status", log_errors = false);
        if !ok return false;
        defer Basic.free(text);
        prefix := "TracerPid:";
        i: s64;
        while i < text.count {
            start := i;
            while i < text.count && text[i] != 10 i += 1;
            if i - start > prefix.count && Basic.memcmp(text.data + start, prefix.data, prefix.count) == 0 {
                start += prefix.count;
                while start < i && (text[start] == 9 || text[start] == 32) start += 1;
                while start < i && text[start] == 48 start += 1;
                return start < i && text[start] >= 49 && text[start] <= 57;
            }
            i += 1;
        }
    } else #if OS == .WINDOWS {
        if #compile_time return false;
        return IsDebuggerPresent() != 0;
    } else #if OS == .MACOS {
        if #compile_time return false;
        // Apple QA1361. On both Darwin LP64 ABIs kp_proc.p_flag follows
        // p_un (two pointers), p_vmspace and p_sigacts. Ignore the tail.
        CTL_KERN :: 1;
        KERN_PROC :: 14;
        KERN_PROC_PID :: 1;
        P_TRACED :: 0x800;
        mib := s32.[CTL_KERN, KERN_PROC, KERN_PROC_PID, getpid()];
        info: [128]u64 = ---;
        length := cast(u64) size_of(info);
        if sysctl(mib.data, 4, info.data, *length, null, 0) != 0 || length < 36 return false;
        flags := (cast(*u32) (info.data + 4)).*;
        return (flags & P_TRACED) != 0;
    }
    return false;
}

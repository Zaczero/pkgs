// Win32: inherit only the three child streams. One owner per Process;
// do not issue concurrent reads on the same synchronous pipe.
#scope_file
#import "Basic";
W :: #import "Windows";
U :: #import "Windows_Utf8";
#if PROCESS_OS == OS {
    Paths :: #import "String";
} else {
    Paths :: #import "String"(PROCESS_OS);
}
kernel32 :: #system_library "kernel32";

STARTUPINFOEXW :: struct {
    cb: u32;
    reserved, desktop, title: *u16;
    x, y, width, height, columns, rows, fill, flags: u32;
    show, reserved_size: u16;
    reserved_data: *u8;
    input, output, error: W.HANDLE;
    attributes: *void;
}
PROCESS_INFORMATION :: struct {
    process, thread: W.HANDLE;
    pid, tid: u32;
}
JOBOBJECT_EXTENDED_LIMIT_INFORMATION :: struct {
    process_time, job_time: s64;
    flags: u32;
    minimum_working_set, maximum_working_set: u64;
    active_process_limit: u32;
    affinity: u64;
    priority, scheduling_class: u32;
    io_counters: [6] u64;
    process_memory, job_memory, peak_process_memory, peak_job_memory: u64;
}
#assert size_of(STARTUPINFOEXW) == 112;
#assert size_of(PROCESS_INFORMATION) == 24;
#assert size_of(JOBOBJECT_EXTENDED_LIMIT_INFORMATION) == 144;

PROC_THREAD_ATTRIBUTE_HANDLE_LIST :: 0x20002;
PROC_THREAD_ATTRIBUTE_JOB_LIST :: 0x2000d;
EXTENDED_STARTUPINFO_PRESENT :: 0x80000;
STARTF_USESTDHANDLES :: 0x100;
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE :: 0x2000;
JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK :: 0x1000;
JobObjectExtendedLimitInformation :: 9;
ERROR_BROKEN_PIPE :: 109;
WAIT_TIMEOUT :: 258;
DUPLICATE_SAME_ACCESS :: 2;
HANDLE_FLAG_INHERIT :: 1;

CreateProcessW :: (image: *u16, command: *u16, process_security, thread_security: *W.SECURITY_ATTRIBUTES, inherit: W.BOOL, flags: u32, environment: *void, directory: *u16, startup: *STARTUPINFOEXW, info: *PROCESS_INFORMATION) -> W.BOOL #foreign kernel32;
InitializeProcThreadAttributeList :: (list: *void, count, flags: u32, size: *u64) -> W.BOOL #foreign kernel32;
UpdateProcThreadAttribute :: (list: *void, flags: u32, attribute: u64, value: *void, size: u64, previous: *void, returned: *u64) -> W.BOOL #foreign kernel32;
DeleteProcThreadAttributeList :: (list: *void) #foreign kernel32;
CreateJobObjectW :: (security: *W.SECURITY_ATTRIBUTES, name: *u16) -> W.HANDLE #foreign kernel32;
SetInformationJobObject :: (job: W.HANDLE, kind: s32, data: *void, size: u32) -> W.BOOL #foreign kernel32;
GetCurrentProcess :: () -> W.HANDLE #foreign kernel32;
DuplicateHandle :: (source_process, source, target_process: W.HANDLE, target: *W.HANDLE, access: u32, inherit: W.BOOL, options: u32) -> W.BOOL #foreign kernel32;
CreatePipe :: (reader, writer: *W.HANDLE, security: *W.SECURITY_ATTRIBUTES, size: u32) -> W.BOOL #foreign kernel32;
SetHandleInformation :: (handle: W.HANDLE, mask, flags: u32) -> W.BOOL #foreign kernel32;
PeekNamedPipe :: (pipe: W.HANDLE, buffer: *void, size: u32, read, available, remaining: *u32) -> W.BOOL #foreign kernel32;
WaitForSingleObject :: (handle: W.HANDLE, milliseconds: u32) -> u32 #foreign kernel32;
GetExitCodeProcess :: (process: W.HANDLE, code: *u32) -> W.BOOL #foreign kernel32;
TerminateProcess :: (process: W.HANDLE, code: u32) -> W.BOOL #foreign kernel32;
GetTickCount64 :: () -> u64 #foreign kernel32;

#scope_export
Pipe :: struct {
    handle: W.HANDLE;
    eof: bool;
}
Process :: struct {
    pid: u32;
    input, output, error: Pipe;
    handle, job: W.HANDLE;
}

// Microsoft CRT argument rules. argv[0] is a path, not an escaped argument.
// NEVER_QUOTE passes raw fragments after argv[0], for non-CRT consumers.
get_quoted_command_string :: (args: [] string) -> string {
    return command_text(args, .QUOTE_IF_NEEDED, temp);
}

#scope_file
command_text :: (args: [] string, quoting: Process_Argument_Quoting, allocator: Allocator) -> string {
    capacity := 0;
    for args {
        // A 32767-unit UTF-16 command including its terminator cannot
        // contain more than three UTF-8 bytes per unit.
        if it.count < 0 || (it.count > 0 && !it.data) {
            W.SetLastError(W.ERROR_INVALID_PARAMETER);
            return "";
        }
        if it.count > 3 * 32767 || capacity > 6 * 32767 {
            W.SetLastError(206); // ERROR_FILENAME_EXCED_RANGE
            return "";
        }
        capacity += 3 + 2 * it.count;
    }
    if !args.count || !args[0].count {
        W.SetLastError(W.ERROR_INVALID_NAME);
        return "";
    }
    text := cast(*u8) alloc(capacity, allocator);
    if !text { W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY); return ""; }
    n := 0;
    for arg, index: args {
        if index { text[n] = 32; n += 1; }
        quote := !arg.count;
        for byte: arg {
            if !byte || (!index && byte == 34) {
                free(text, allocator);
                W.SetLastError(W.ERROR_INVALID_NAME);
                return "";
            }
            if byte == 32 || byte == 9 || byte == 34 quote = true;
        }
        if index && quoting == .NEVER_QUOTE quote = false;
        if quote { text[n] = 34; n += 1; }
        slashes := 0;
        for byte: arg {
            if quote && byte == 34 {
                // Double the preceding backslashes, then escape this quote.
                while slashes { text[n] = 92; n += 1; slashes -= 1; }
                text[n] = 92; n += 1;
            }
            text[n] = byte; n += 1;
            if byte == 92 slashes += 1;
            else slashes = 0;
        }
        if quote {
            if index {
                while slashes { text[n] = 92; n += 1; slashes -= 1; }
            }
            text[n] = 34; n += 1;
        }
    }
    return to_string(text, n);
}

#scope_module
parse_command_line :: (command: string) -> success: bool, arguments: [..] string {
    args: [..] string;
    if !command.count return false, args; // Empty asks for the caller's image!
    line, ok, _ := U.utf8_to_wide(command);
    if !ok return false, args;
    defer free(line);
    count: s32;
    argv := W.CommandLineToArgvW(line, *count);
    if !argv return false, args;
    defer W.LocalFree(argv);
    for 0..cast(int) count - 1 {
        arg, converted := U.wide_to_utf8(argv[it]);
        if !converted {
            free_parsed_command(args);
            return false, .{};
        }
        array_add(*args, arg);
    }
    return true, args;
}

#scope_file
close_handle :: (handle: *W.HANDLE) -> bool {
    if handle.* == null return false;
    if W.CloseHandle(handle.*) == .FALSE return false;
    handle.* = null;
    return true;
}

// Never mutate the caller's handles. A GUI parent may lack stdout/stderr;
// supply a valid inheritable NUL handle in that case.
child_output :: (standard: u32, target: *W.HANDLE) -> bool {
    source := W.GetStdHandle(standard);
    if source == W.INVALID_HANDLE_VALUE return false;
    if source == null {
        name: [4] u16 = .[78, 85, 76, 0];
        security: W.SECURITY_ATTRIBUTES;
        security.nLength = size_of(W.SECURITY_ATTRIBUTES);
        security.bInheritHandle = .TRUE;
        file := W.CreateFileW(name.data, W.GENERIC_WRITE, W.FILE_SHARE_READ | W.FILE_SHARE_WRITE, *security, W.OPEN_EXISTING, 0, null);
        if file == W.INVALID_HANDLE_VALUE return false;
        target.* = file;
        return true;
    }
    current := GetCurrentProcess();
    return DuplicateHandle(current, source, current, target, 0, .TRUE, DUPLICATE_SAME_ACCESS) != .FALSE;
}

// CreatePipe's output parameters are undefined on failure. Publish both
// handles to the cleanup owner only after it succeeds.
child_pipe :: (parent, child: *W.HANDLE, input: bool) -> bool {
    reader, writer: W.HANDLE;
    if CreatePipe(*reader, *writer, null, 0) == .FALSE return false;
    if input { parent.* = writer; child.* = reader; }
    else { parent.* = reader; child.* = writer; }
    return SetHandleInformation(child.*, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) != .FALSE;
}

#scope_export
// Failure leaves process unchanged. GetLastError reports the launch error.
// Reap with get_process_result and release the pipes with deinit; either
// operation alone may leave resources owned by the caller.
create_process :: (
    process: *Process,
    args: .. string,
    working_directory := "",
    capture_and_return_output := false,
    arg_quoting := Process_Argument_Quoting.QUOTE_IF_NEEDED,
    kill_process_if_parent_exits := true
) -> success: bool {
    if process == null || process.pid || process.handle != null || process.job != null ||
       process.input.handle != null || process.output.handle != null || process.error.handle != null {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return false;
    }
    error := launch_process(process, args, working_directory, capture_and_return_output, arg_quoting, kill_process_if_parent_exits);
    if error { W.SetLastError(error); return false; }
    return true;
}

#scope_file
launch_process :: (process: *Process, args: [] string, cwd: string, capture: bool, quoting: Process_Argument_Quoting, parent_bound: bool) -> u32 {
    command := command_text(args, quoting, context.allocator);
    if !command return W.GetLastError();
    defer free(command.data);
    line, ok, units := U.utf8_to_wide(command);
    if !ok return W.GetLastError();
    defer free(line);
    if units >= 32767 return 206;
    directory: *u16;
    if cwd.count {
        directory, ok, _ = U.utf8_to_wide(cwd);
        if !ok return W.GetLastError();
    }
    defer if directory free(directory);

    // Bare names use CreateProcessW's search. Explicit paths name the
    // exact executable (including extensionless builds) relative to cwd.
    image: *u16;
    if Paths.path_filename(args[0]).count != args[0].count {
        path := Paths.path_join(cwd, args[0]);
        if !path return W.ERROR_NOT_ENOUGH_MEMORY;
        defer free(path.data);
        image, ok, _ = U.utf8_to_wide(path);
        if !ok return W.GetLastError();
    }
    defer if image free(image);

    child: Process;
    transferred := false;
    defer if !transferred {
        close_handle(*child.input.handle);
        close_handle(*child.output.handle);
        close_handle(*child.error.handle);
        close_handle(*child.job);
    }
    streams: [3] W.HANDLE;
    defer { for * streams close_handle(it); }
    if !child_pipe(*child.input.handle, *streams[0], true) return W.GetLastError();
    if capture {
        if !child_pipe(*child.output.handle, *streams[1], false) return W.GetLastError();
        if !child_pipe(*child.error.handle, *streams[2], false) return W.GetLastError();
    } else {
        child.output.eof = true;
        child.error.eof = true;
        if !child_output(W.STD_OUTPUT_HANDLE, *streams[1]) return W.GetLastError();
        if !child_output(W.STD_ERROR_HANDLE, *streams[2]) return W.GetLastError();
    }

    startup: STARTUPINFOEXW;
    startup.cb = size_of(STARTUPINFOEXW);
    startup.flags = STARTF_USESTDHANDLES;
    startup.input = streams[0];
    startup.output = streams[1];
    startup.error = streams[2];
    count: u32 = 1;
    if parent_bound count += 1;
    bytes: u64;
    InitializeProcThreadAttributeList(null, count, 0, *bytes);
    if !bytes return W.GetLastError();
    startup.attributes = alloc(cast(int) bytes);
    if !startup.attributes return W.ERROR_NOT_ENOUGH_MEMORY;
    defer free(startup.attributes);
    if InitializeProcThreadAttributeList(startup.attributes, count, 0, *bytes) == .FALSE return W.GetLastError();
    defer DeleteProcThreadAttributeList(startup.attributes);
    if UpdateProcThreadAttribute(startup.attributes, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, streams.data, 3 * size_of(W.HANDLE), null, null) == .FALSE return W.GetLastError();
    if parent_bound {
        // Windows 10+: assign at creation, not after a vulnerable interval
        // between creation and assignment. Bind only the direct child.
        child.job = CreateJobObjectW(null, null);
        if child.job == null return W.GetLastError();
        limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION;
        limits.flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK;
        if SetInformationJobObject(child.job, JobObjectExtendedLimitInformation, *limits, size_of(JOBOBJECT_EXTENDED_LIMIT_INFORMATION)) == .FALSE return W.GetLastError();
        if UpdateProcThreadAttribute(startup.attributes, 0, PROC_THREAD_ATTRIBUTE_JOB_LIST, *child.job, size_of(W.HANDLE), null, null) == .FALSE return W.GetLastError();
    }
    info: PROCESS_INFORMATION;
    if CreateProcessW(image, line, null, null, .TRUE, EXTENDED_STARTUPINFO_PRESENT, null, directory, *startup, *info) == .FALSE return W.GetLastError();
    W.CloseHandle(info.thread);
    child.handle = info.process;
    child.pid = info.pid;
    process.* = child;
    transferred = true;
    return 0;
}

#scope_export
// Blocking write, returning the accepted prefix even on failure. As on
// POSIX, large duplex conversations need a separate writer and reader.
write_to_process :: (process: *Process, data: [] u8) -> success: bool, bytes_written: int {
    if !process || process.input.handle == null return false, 0;
    written := 0;
    while written < data.count {
        amount := cast(u32) min(data.count - written, 65536);
        sent: u32;
        if W.WriteFile(process.input.handle, data.data + written, amount, *sent) == .FALSE || !sent return false, written;
        written += cast(int) sent;
    }
    return true, written;
}

close_process_stdin :: (process: *Process) -> success: bool {
    if !process return false;
    return close_handle(*process.input.handle);
}

// Probe before a synchronous read. This endpoint has a single reader, so
// the probed bytes cannot disappear between PeekNamedPipe and ReadFile.
read_pipe :: (pipe: *Pipe, buffer: [] u8) -> success: bool, bytes_read: int {
    if !pipe || pipe.handle == null return false, 0;
    if pipe.eof || !buffer.count return true, 0;
    available: u32;
    if PeekNamedPipe(pipe.handle, null, 0, null, *available, null) != .FALSE {
        if !available return true, 0;
        amount := cast(u32) min(buffer.count, cast(int) available);
        received: u32;
        if W.ReadFile(pipe.handle, buffer.data, amount, *received) != .FALSE return true, cast(int) received;
    }
    if W.GetLastError() != ERROR_BROKEN_PIPE return false, 0;
    pipe.eof = true;
    return true, 0;
}

#scope_module
monotonic_milliseconds :: () -> s64 {
    return cast(s64) GetTickCount64();
}

read_process_until :: (process: *Process, output_buffer: [] u8, error_buffer: [] u8, deadline: s64, poll_if_expired: bool) -> result: Process_Read_Result {
    result: Process_Read_Result;
    if !process || (!output_buffer.count && !error_buffer.count) {
        result.status = .FAILED;
        return result;
    }
    while true {
        if process.output.eof && process.error.eof {
            result.status = .END_OF_FILE;
            return result;
        }
        output := !process.output.eof && output_buffer.count != 0;
        errors := !process.error.eof && error_buffer.count != 0;
        if !output && !errors {
            result.status = .FAILED;
            return result;
        }
        if !poll_if_expired && milliseconds_until(deadline) == 0 {
            result.status = .TIMED_OUT;
            return result;
        }
        // One bounded turn per stream even when the other never goes idle.
        ok: bool;
        if output {
            ok, result.output_bytes = read_pipe(*process.output, output_buffer);
            if !ok { result.status = .FAILED; return result; }
        }
        if errors {
            ok, result.error_bytes = read_pipe(*process.error, error_buffer);
            if !ok { result.status = .FAILED; return result; }
        }
        if result.output_bytes || result.error_bytes {
            result.status = .DATA;
            return result;
        }
        if (output && process.output.eof) || (errors && process.error.eof) continue;
        if milliseconds_until(deadline) == 0 {
            result.status = .TIMED_OUT;
            return result;
        }
        sleep_milliseconds(1);
    }
    return result;
}

get_process_result_until :: (process: *Process, deadline: s64) -> success: bool, result: Process_Result {
    result: Process_Result;
    if !process || process.handle == null return false, result;
    while true {
        left := milliseconds_until(deadline);
        wait: u32 = 0xffffffff;
        if left >= 0 wait = cast(u32) min(left, 0xfffffffe);
        status := WaitForSingleObject(process.handle, wait);
        if status == WAIT_TIMEOUT {
            if milliseconds_until(deadline) != 0 continue;
            result.type = .STILL_RUNNING;
            return true, result;
        }
        if status != 0 return false, result;
        // A signalled handle, not the numeric exit code (259 is legal),
        // proves termination. Keep the two read ends until deinit.
        code: u32;
        if GetExitCodeProcess(process.handle, *code) == .FALSE return false, result;
        if process.job != null && !close_handle(*process.job) return false, result;
        if !close_handle(*process.handle) return false, result;
        process.pid = 0;
        result.type = .EXITED;
        result.exit_code = cast,no_check(s32) code;
        return true, result;
    }
    return false, result;
}

#scope_export
// Termination is asynchronous. Wait on this same handle to collect it.
kill_process :: (process: *Process) -> success: bool {
    if !process || process.handle == null return false;
    return TerminateProcess(process.handle, 1) != .FALSE;
}

// Release streams and collect an already-finished child. A running child
// remains owned (including its parent-death job) until the caller waits.
deinit :: (process: *Process) {
    if !process return;
    close_handle(*process.input.handle);
    close_handle(*process.output.handle);
    close_handle(*process.error.handle);
    process.output.eof = true;
    process.error.eof = true;
    if process.handle != null get_process_result(process, 0);
}

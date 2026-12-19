#scope_file
#import "Basic";
#if PROCESS_OS == .WINDOWS && (PROCESS_CPU == .X64 || PROCESS_CPU == .ARM64) {
    #load "windows.jai";
} else #if (PROCESS_OS == .LINUX || PROCESS_OS == .MACOS) && (PROCESS_CPU == .X64 || PROCESS_CPU == .ARM64) {
    #load "posix.jai";
} else {
    #load "../POSIX/requires_native.jai";
}

#scope_file
Basic :: #import "Basic";

#scope_export

create_process_from_command :: (
    process: *Process,
    command: string,
    working_directory := "",
    capture_and_return_output := false,
    kill_process_if_parent_exits := PROCESS_OS != .MACOS,
    arg_quoting: Process_Argument_Quoting = .QUOTE_IF_NEEDED
) -> success: bool {
    parsed, args := parse_command_line(command);
    if !parsed return false;
    launched := create_process(
        process,
        ..args,
        working_directory = working_directory,
        capture_and_return_output = capture_and_return_output,
        arg_quoting = arg_quoting,
        kill_process_if_parent_exits = kill_process_if_parent_exits
    );
    if !launched {
        saved := process_error();
        free_parsed_command(args);
        restore_process_error(saved);
        return false;
    }
    free_parsed_command(args);
    return true;
}

// Reads whatever either stream has, waiting up to timeout_ms (forever when
// negative) for the first byte. END_OF_FILE means both streams are finished.
read_process :: (process: *Process, output_buffer: [] u8, error_buffer: [] u8, timeout_ms: s64 = -1) -> result: Process_Read_Result {
    return read_process_until(process, output_buffer, error_buffer, deadline_after(timeout_ms), poll_if_expired = true);
}

// Success is false only when reading fails; a timeout reads nothing, and the
// streams' `eof` flags say when the child has finished writing.
read_from_process :: (process: *Process, output_buffer: [] u8, error_buffer: [] u8, timeout_ms: s64 = -1) -> success: bool, output_bytes: int, error_bytes: int {
    result := read_process(process, output_buffer, error_buffer, timeout_ms);
    if result.status == .FAILED return false, 0, 0;
    return true, result.output_bytes, result.error_bytes;
}

// Waits up to timeout_ms (forever when negative) for the child to finish.
// A child still running when the time is up reads as STILL_RUNNING.
get_process_result :: (process: *Process, timeout_ms: s64 = -1) -> success: bool, result: Process_Result {
    return get_process_result_until(process, deadline_after(timeout_ms));
}

#scope_module
// Captured output is allocated from context.allocator and owned by the caller.
execute_command :: (
    args: .. string,
    working_directory := "",
    capture_and_return_output := false,
    print_captured_output := false,
    timeout_ms: s64 = -1,
    arg_quoting := Process_Argument_Quoting.QUOTE_IF_NEEDED
) -> process_result: Process_Result, output_string := "", error_string := "", timeout_reached := false {
    process_result: Process_Result;
    output_string: string;
    error_string: string;
    process: Process;
    if !create_process(
        *process,
        ..args,
        working_directory = working_directory,
        capture_and_return_output = capture_and_return_output,
        arg_quoting = arg_quoting
    ) {
        process_result.type = .FAILED_TO_LAUNCH;
        return process_result, output_string, error_string, false;
    }
    failed := !close_process_stdin(*process);

    deadline := deadline_after(timeout_ms);
    timeout_reached := false;

    output: [..] u8;
    errors: [..] u8;
    if !failed && capture_and_return_output {
        output_chunk: [4096] u8;
        error_chunk: [4096] u8;
        while true {
            read := read_process_until(*process, output_chunk, error_chunk, deadline, poll_if_expired = false);
            if !append_bytes(*output, output_chunk.data, read.output_bytes) || !append_bytes(*errors, error_chunk.data, read.error_bytes) {
                failed = true;
                break;
            }
            if read.status == .FAILED { failed = true; break; }
            if read.status == .TIMED_OUT {
                timeout_reached = true;
                break;
            }
            if read.status == .END_OF_FILE break;
            if print_captured_output {
                write_string(to_string(output_chunk.data, read.output_bytes));
                write_string(to_string(error_chunk.data, read.error_bytes), to_standard_error = true);
            }
        }
    }
    if !timeout_reached && !failed {
        collected: bool;
        collected, process_result = get_process_result_until(*process, deadline);
        failed = !collected;
        timeout_reached = collected && process_result.type == .STILL_RUNNING;
    }
    if failed || timeout_reached {
        saved := process_error();
        // Wait for this child only: a grandchild may still hold the pipes.
        kill_process(*process);
        collected: bool;
        collected, process_result = get_process_result(*process);
        if !failed && !collected saved = process_error();
        deinit(*process);
        if failed || !collected {
            process_result.type = .FAILED_TO_COLLECT;
            restore_process_error(saved);
        }
    } else {
        deinit(*process);
    }
    output_string.data = output.data;
    output_string.count = output.count;
    error_string.data = errors.data;
    error_string.count = errors.count;
    return process_result, output_string, error_string, timeout_reached;
}

execute_command_line :: (
    command: string,
    working_directory := "",
    capture_and_return_output := false,
    print_captured_output := false,
    timeout_ms: s64 = -1,
    arg_quoting := Process_Argument_Quoting.QUOTE_IF_NEEDED
) -> process_result: Process_Result, output_string := "", error_string := "", timeout_reached := false {
    parsed, args := parse_command_line(command);
    if !parsed {
        process_result: Process_Result;
        process_result.type = .FAILED_TO_LAUNCH;
        return process_result, "", "", false;
    }
    result, output, errors, expired := execute_command(
        ..args,
        working_directory = working_directory,
        capture_and_return_output = capture_and_return_output,
        print_captured_output = print_captured_output,
        timeout_ms = timeout_ms,
        arg_quoting = arg_quoting
    );
    if result.type == .FAILED_TO_LAUNCH || result.type == .FAILED_TO_COLLECT {
        saved := process_error();
        free_parsed_command(args);
        restore_process_error(saved);
    } else {
        free_parsed_command(args);
    }
    return result, output, errors, expired;
}

#scope_file
#if PROCESS_OS == .WINDOWS {
    Win :: #import "Windows";
    process_error :: Win.GetLastError;
    restore_process_error :: Win.SetLastError;
} else {
    process_error :: () -> s32 { return __errno_location().*; }
    restore_process_error :: (value: s32) { __errno_location().* = value; }
}

#scope_export
break_command_into_strings :: (command: string) -> [..] string {
    success, result := parse_command_line(command);
    if !success return .{};
    return result;
}

free_parsed_command :: (arguments: [..] string) {
    index: int = 0;
    while index < cast(int) arguments.count {
        if arguments[index].data != null Basic.free(arguments[index].data);
        index += 1;
    }
    array_free(arguments);
}

#scope_module

// A negative deadline means none.
deadline_after :: (timeout_ms: s64) -> s64 {
    if timeout_ms < 0 return -1;
    now := monotonic_milliseconds();
    if timeout_ms > S64_MAX - now return S64_MAX;
    return now + timeout_ms;
}

milliseconds_until :: (deadline: s64) -> s64 {
    if deadline < 0 return -1;
    left := deadline - monotonic_milliseconds();
    if left <= 0 return 0;
    return left;
}

#scope_file

append_bytes :: (bytes: *[..] u8, data: *u8, count: s64) -> bool {
    if count <= 0 return true;
    if count > S64_MAX - bytes.count return false;
    chunk: []u8 = .{count, data};
    array_add(bytes, ..chunk);
    return true;
}

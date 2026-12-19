// POSIX child processes: fork/execvp on Linux, posix_spawnp on macOS.
// Socket input, polled output pipes and waitpid share one ownership model.

#scope_file
#import "Basic";
Basic :: #import "Basic";

#scope_module

#if PROCESS_OS == .MACOS {
    #if PROCESS_OS == OS && PROCESS_CPU == CPU {
        #import "Darwin";
    } else {
        #import "Darwin"(PROCESS_OS, PROCESS_CPU);
    }
    #load "spawn.jai";
} else #if PROCESS_OS == OS && PROCESS_CPU == CPU {
    #import "POSIX";
} else {
    #import "POSIX"(PROCESS_OS, PROCESS_CPU);
}

// Only the raw POSIX ABI is needed. Socket's public enums describe the
// target and are not the right types for a cross-stage host launch.
socketpair :: (domain: s32, kind: s32, protocol: s32, pair: *[2] s32) -> s32 #foreign libc;
send :: (fd: s32, data: *void, count: size_t, flags: s32) -> ssize_t #foreign libc;

#scope_export

// One end of a stream to or from the child. `eof` is set once reading it has
// returned end of file; a stream that is not captured starts at end of file.
Pipe :: struct {
    handle: s32 = -1;
    eof: bool;
}

// `pid` is nonzero exactly while there is a child left to reap: collecting
// its result resets it, so a stale pid is never signalled.
Process :: struct {
    pid: s32;
    input: Pipe;
    output: Pipe;
    error: Pipe;
}

// macOS has no parent-death signal. There the default is false and an
// explicit request fails with ENOTSUP before creating a child. As with
// execvp, don't mutate the process environment concurrently with launch.
create_process :: (
    process: *Process,
    args: .. string,
    working_directory := "",
    capture_and_return_output := false,
    arg_quoting := Process_Argument_Quoting.QUOTE_IF_NEEDED,
    kill_process_if_parent_exits := PROCESS_OS != .MACOS
) -> success: bool {
    if process == null || process.pid != 0 || args.count <= 0 return false;
    // A reaped child may still have readable output. Never overwrite it.
    if process.input.handle >= 0 || process.output.handle >= 0 || process.error.handle >= 0 return false;
    for args if !is_c_compatible(it) return false;
    if !is_c_compatible(working_directory) return false;

    #if PROCESS_OS == .MACOS {
        if kill_process_if_parent_exits {
            __error().* = ENOTSUP;
            return false;
        }
    }
    // Everything the child reads is built before fork: after it, the child
    // may only make async-signal-safe calls until exec replaces it.
    strings_size := working_directory.count + 1;
    for args strings_size += it.count + 1;
    argv_size := (args.count + 1) * size_of(*u8);
    block := cast(*u8) alloc(argv_size + strings_size);
    if block == null return false;
    argv := cast(**u8) block;
    cursor := block + argv_size;
    for args {
        argv[it_index] = cursor;
        cursor = copy_c_string(cursor, it);
    }
    argv[args.count] = null;
    directory: *u8;
    if working_directory.count {
        directory = cursor;
        copy_c_string(cursor, working_directory);
    }

    #if PROCESS_OS == .MACOS {
        launch_error := spawn_process(process, argv, directory, capture_and_return_output);
        Basic.free(block);
        if launch_error != 0 {
            __error().* = launch_error;
            return false;
        }
        return true;
    } else {
        defer {
            saved := __errno_location().*;
            Basic.free(block);
            __errno_location().* = saved;
        }
        // Every descriptor is close-on-exec; the child's dup2 onto 0, 1 and 2
        // clears the flag on the copies it keeps.
        status_pipe: [2] s32 = .[-1, -1];
        input: [2] s32 = .[-1, -1];
        output_pipe: [2] s32 = .[-1, -1];
        error_pipe: [2] s32 = .[-1, -1];
        if pipe2(*status_pipe, O_CLOEXEC) != 0 return false;
        // A socket rather than a pipe, so a write to a child that has exited
        // fails with EPIPE instead of raising SIGPIPE.
        if socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, *input) != 0 {
            close_pairs(*status_pipe, *input, *output_pipe, *error_pipe);
            return false;
        }
        if capture_and_return_output {
            if pipe2(*output_pipe, O_CLOEXEC) != 0 || pipe2(*error_pipe, O_CLOEXEC) != 0 {
                close_pairs(*status_pipe, *input, *output_pipe, *error_pipe);
                return false;
            }
        }
        if capture_and_return_output && (!set_nonblocking(output_pipe[0]) || !set_nonblocking(error_pipe[0])) {
            close_pairs(*status_pipe, *input, *output_pipe, *error_pipe);
            return false;
        }
        // The child moves its ends onto 0, 1 and 2; none of them, nor the status
        // pipe it reports through, may already sit there, where a dup2 would
        // overwrite it.
        failure_status := move_above_standard_streams(*status_pipe[1]);
        child_input := move_above_standard_streams(*input[1]);
        child_output := move_above_standard_streams(*output_pipe[1]);
        child_error := move_above_standard_streams(*error_pipe[1]);
        if failure_status < 0 || child_input < 0 || (capture_and_return_output && (child_output < 0 || child_error < 0)) {
            close_pairs(*status_pipe, *input, *output_pipe, *error_pipe);
            return false;
        }

        parent := getpid();
        pid := fork();
        if pid < 0 {
            close_pairs(*status_pipe, *input, *output_pipe, *error_pipe);
            return false;
        }
        if pid == 0 {
            // Under #run this is a copy of the compiler, still executing
            // compile-time code. That is safe only while no other compiler thread
            // can hold a lock the copy needs: the compiler's only other thread is
            // parked joining this one.
            // The signal follows the thread that forked, not the whole process.
            if kill_process_if_parent_exits {
                if prctl(PR_SET_PDEATHSIG, cast(u64) SIGKILL, cast(u64) 0, cast(u64) 0, cast(u64) 0) != 0 child_fail(failure_status);
                // The parent may have exited before the request took effect.
                if getppid() != parent _exit(127);
            }
            // An ignored SIGPIPE survives exec; the child starts with the default,
            // which a zeroed action names.
            default_action: sigaction_t;
            sigaction(SIGPIPE, *default_action, null);
            if dup2(child_input, STDIN_FILENO) < 0 child_fail(failure_status);
            if capture_and_return_output {
                if dup2(child_output, STDOUT_FILENO) < 0 child_fail(failure_status);
                if dup2(child_error, STDERR_FILENO) < 0 child_fail(failure_status);
            }
            if directory && chdir(directory) != 0 child_fail(failure_status);
            execvp(argv[0], argv);
            child_fail(failure_status);
        }

        close_descriptor(*status_pipe[1]);
        close_descriptor(*input[1]);
        close_descriptor(*output_pipe[1]);
        close_descriptor(*error_pipe[1]);

        // Exec closes the status pipe; a failing child writes its errno first.
        child_errno: s32;
        reported: s64;
        while true {
            reported = read(status_pipe[0], *child_errno, size_of(s32));
            if reported >= 0 || errno() != EINTR break;
        }
        read_error := __errno_location().*;
        close_descriptor(*status_pipe[0]);
        if reported != 0 {
            // Never wait on an unconfirmed exec with undrained pipes.
            if reported != size_of(s32) {
                kill(pid, SIGKILL);
                child_errno = EIO;
                if reported < 0 child_errno = read_error;
            }
            status: s32;
            while waitpid(pid, *status, 0) < 0 && errno() == EINTR {}
            __errno_location().* = child_errno;
            close_pairs(*status_pipe, *input, *output_pipe, *error_pipe);
            return false;
        }

        process.* = .{};
        process.pid = pid;
        process.input.handle = input[0];
        if capture_and_return_output {
            process.output.handle = output_pipe[0];
            process.error.handle = error_pipe[0];
        } else {
            process.output.eof = true;
            process.error.eof = true;
        }
        return true;
    }
}

// Writes all of `data` unless the child stops reading.
write_to_process :: (process: *Process, data: [] u8) -> success: bool, bytes_written: int {
    if process == null || process.input.handle < 0 return false, 0;
    written := 0;
    while written < data.count {
        sent := send(process.input.handle, data.data + written, cast(u64) (data.count - written), MSG_NOSIGNAL);
        if sent == 0 return false, written;
        if sent < 0 {
            if errno() == EINTR continue;
            return false, written;
        }
        written += sent;
    }
    return true, written;
}

close_process_stdin :: (process: *Process) -> success: bool {
    if process == null || process.input.handle < 0 return false;
    return close_descriptor(*process.input.handle);
}

#scope_module

read_process_until :: (process: *Process, output_buffer: [] u8, error_buffer: [] u8, deadline: s64, poll_if_expired: bool) -> result: Process_Read_Result {
    result: Process_Read_Result;
    if process == null || (output_buffer.count == 0 && error_buffer.count == 0) {
        result.status = .FAILED;
        return result;
    }
    if (!process.output.eof && process.output.handle < 0) || (!process.error.eof && process.error.handle < 0) {
        result.status = .FAILED;
        return result;
    }
    while true {
        if process.output.eof && process.error.eof {
            result.status = .END_OF_FILE;
            return result;
        }
        polled: [2] pollfd;
        streams: [2] *Pipe;
        buffers: [2] [] u8;
        count := 0;
        if !process.output.eof && output_buffer.count {
            polled[count] = .{fd = process.output.handle, events = POLLIN};
            streams[count] = *process.output;
            buffers[count] = output_buffer;
            count += 1;
        }
        if !process.error.eof && error_buffer.count {
            polled[count] = .{fd = process.error.handle, events = POLLIN};
            streams[count] = *process.error;
            buffers[count] = error_buffer;
            count += 1;
        }
        // Nothing to read into but a stream still open: waiting forever
        // would never end.
        if count == 0 {
            result.status = .FAILED;
            return result;
        }
        left := milliseconds_until(deadline);
        // A standalone read can probe ready data at zero; command capture
        // must stop even if the child never stops writing.
        if left == 0 && !poll_if_expired {
            result.status = .TIMED_OUT;
            return result;
        }
        wait := cast(s32) min(left, S32_MAX);
        ready := poll(polled.data, cast(nfds_t) count, wait);
        if ready < 0 {
            if errno() == EINTR continue;
            result.status = .FAILED;
            return result;
        }
        if ready == 0 {
            if left > S32_MAX continue; // Only the poll slice expired.
            result.status = .TIMED_OUT;
            return result;
        }
        for 0..count-1 {
            if polled[it].revents & POLLNVAL {
                result.status = .FAILED;
                return result;
            }
            if !polled[it].revents continue;
            success, bytes := read_pipe(streams[it], buffers[it]);
            if !success {
                result.status = .FAILED;
                return result;
            }
            if streams[it] == *process.output result.output_bytes = bytes;
            else result.error_bytes = bytes;
        }
        if result.output_bytes || result.error_bytes {
            result.status = .DATA;
            return result;
        }
    }
    return result;
}

#scope_export

// Reads what is available without blocking.
read_pipe :: (pipe: *Pipe, buffer: [] u8) -> success: bool, bytes_read: int {
    if !pipe || pipe.handle < 0 return false, 0;
    if buffer.count == 0 return true, 0;
    while true {
        count := read(pipe.handle, buffer.data, cast(size_t) buffer.count);
        if count > 0 return true, count;
        if count == 0 {
            pipe.eof = true;
            return true, 0;
        }
        error := errno();
        if error == EINTR continue;
        if error == EAGAIN return true, 0;
        return false, 0;
    }
    return false, 0;
}

#scope_module

get_process_result_until :: (process: *Process, deadline: s64) -> success: bool, result: Process_Result {
    result: Process_Result;
    if process == null || process.pid == 0 return false, result;
    while true {
        status: s32;
        options: s32 = WNOHANG;
        if deadline < 0 options = 0;
        reaped := waitpid(process.pid, *status, options);
        if reaped < 0 {
            error := errno();
            if error == EINTR continue;
            if error == ECHILD process.pid = 0;
            return false, result;
        }
        if reaped == process.pid {
            process.pid = 0;
            if WIFSIGNALED(status) {
                result.type = .SIGNALED;
                result.signal = WTERMSIG(status);
            } else {
                result.type = .EXITED;
                result.exit_code = WEXITSTATUS(status);
            }
            return true, result;
        }
        wait := milliseconds_until(deadline);
        if wait == 0 {
            result.type = .STILL_RUNNING;
            return true, result;
        }
        pause: timespec;
        pause.tv_nsec = 1000000;
        nanosleep(*pause, null);
    }
    return false, result;
}

#scope_export

kill_process :: (process: *Process) -> success: bool {
    if process == null || process.pid <= 0 return false;
    return kill(process.pid, SIGKILL) == 0;
}

// Closes the streams and reaps the child if it has finished. A child still
// running keeps its pid, so it can be killed or waited for afterwards.
deinit :: (process: *Process) {
    if process == null return;
    close_descriptor(*process.input.handle);
    close_descriptor(*process.output.handle);
    close_descriptor(*process.error.handle);
    process.output.eof = true;
    process.error.eof = true;
    if process.pid > 0 {
        status: s32;
        if waitpid(process.pid, *status, WNOHANG) == process.pid process.pid = 0;
    }
}

// The command as a shell would read it back, for messages; temporary storage.
get_quoted_command_string :: (args: [] string) -> string {
    size := 0;
    for args size += 3 + 2 * it.count;
    text := cast(*u8) talloc(size);
    if text == null return "";
    count := 0;
    for args {
        if it_index {
            text[count] = #char " ";
            count += 1;
        }
        quoted := needs_quotes(it);
        if quoted { text[count] = #char "\""; count += 1; }
        for byte: it {
            if quoted && (byte == #char "\"" || byte == #char "\\" || byte == #char "$" || byte == #char "`") {
                text[count] = #char "\\";
                count += 1;
            }
            text[count] = byte;
            count += 1;
        }
        if quoted { text[count] = #char "\""; count += 1; }
    }
    return to_string(text, count);
}

#scope_file

// A NUL byte would end the C string early and silently change the argument.
is_c_compatible :: (text: string) -> bool {
    for text if it == 0 return false;
    return true;
}

copy_c_string :: (destination: *u8, text: string) -> next: *u8 {
    memcpy(destination, text.data, text.count);
    destination[text.count] = 0;
    return destination + text.count + 1;
}

#scope_module
close_pairs :: (pairs: .. *[2] s32) {
    saved := __errno_location().*;
    defer __errno_location().* = saved;
    for pairs {
        close_descriptor(*it.*[0]);
        close_descriptor(*it.*[1]);
    }
}

close_descriptor :: (handle: *s32) -> bool {
    value := handle.*;
    if value < 0 return false;
    handle.* = -1;
    return close(value) == 0;
}

// The descriptor moved to 3 or above, still close-on-exec; -1 stays -1.
move_above_standard_streams :: (handle: *s32) -> s32 {
    if handle.* < 0 || handle.* > STDERR_FILENO return handle.*;
    moved := fcntl(handle.*, F_DUPFD_CLOEXEC, 3);
    if moved < 0 return -1; // Caller still owns the original descriptor.
    close_descriptor(handle);
    handle.* = moved;
    return moved;
}

set_nonblocking :: (handle: s32) -> bool {
    flags := fcntl(handle, F_GETFL);
    return flags >= 0 && fcntl(handle, F_SETFL, flags | O_NONBLOCK) == 0;
}

#if PROCESS_OS == .LINUX {
// Reports errno to the parent through the status pipe, then exits without
// running the exit handlers a copy of the parent's process would share.
child_fail :: (status_pipe: s32) {
    error := errno();
    while write(status_pipe, *error, size_of(s32)) < 0 && errno() == EINTR {}
    _exit(127);
}
}

monotonic_milliseconds :: () -> s64 {
    now: timespec;
    clock_gettime(.CLOCK_MONOTONIC, *now);
    return now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

#scope_file

needs_quotes :: (argument: string) -> bool {
    if argument.count == 0 return true;
    for argument {
        if it == #char " " || it == #char "\t" || it == #char "\n" || it == #char "\""
            || it == #char "'" || it == #char "\\" || it == #char "$" || it == #char "`"
            return true;
    }
    return false;
}

#scope_module

parse_command_line :: (command: string) -> success: bool, arguments: [..] string {
    result: [..] string;
    if command.count < 0 || (command.count > 0 && command.data == null) return false, result;
    word_bytes: [..]u8;
    quote: u8;
    escaped := false;
    have_word := false;
    index: int = 0;
    success := true;
    while index < cast(int) command.count {
        byte := command[index];
        if byte == 0 { success = false; break; }
        if escaped {
            if !process_append_byte(*word_bytes, byte) {
                success = false;
                break;
            }
            escaped = false;
            have_word = true;
            index += 1;
            continue;
        }
        if byte == 92 && quote != 39 {
            escaped = true;
            have_word = true;
            index += 1;
            continue;
        }
        if quote != 0 {
            if byte == quote { quote = 0; have_word = true; }
            else if !process_append_byte(*word_bytes, byte) {
                success = false;
                break;
            }
            index += 1;
            continue;
        }
        if byte == 34 || byte == 39 { quote = byte; have_word = true; index += 1; continue; }
        whitespace := byte == 32 || byte == 9 || byte == 10 || byte == 13;
        if whitespace && quote == 0 {
            if have_word {
                copied := process_copy_string(word_bytes.data, word_bytes.count);
                if (word_bytes.count > 0 && copied.count != word_bytes.count) { success = false; break; }
                array_add(*result, copied);
                word_bytes.count = 0;
                have_word = false;
            }
        } else {
            if !process_append_byte(*word_bytes, byte) {
                success = false;
                break;
            }
            have_word = true;
        }
        index += 1;
    }
    if escaped || quote != 0 { success = false; }
    if success && have_word {
        copied := process_copy_string(word_bytes.data, word_bytes.count);
        if word_bytes.count > 0 && copied.count != word_bytes.count success = false;
        else array_add(*result, copied);
    }
    array_free(word_bytes);
    if !success {
        free_parsed_command(result);
        result = .{};
    }
    return success, result;
}

#scope_file

process_append_byte :: (bytes: *[..]u8, value: u8) -> bool {
    if bytes == null return false;
    array_add(bytes, value);
    return true;
}

process_copy_string :: (data: *u8, count: int) -> result: string {
    result: string;
    if count <= 0 return result;
    if data == null return result;
    result.data = cast(*u8) alloc(count);
    if result.data == null return result;
    result.count = count;
    index: int = 0;
    while index < count { result[index] = data[index]; index += 1; }
    return result;
}

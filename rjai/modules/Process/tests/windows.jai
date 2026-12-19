// Build to an absolute path containing spaces and non-ASCII characters.
// Pass a different, existing absolute working directory without a trailing slash.
#import "Basic";
P :: #import "Process";
W :: #import "Windows";
kernel32 :: #system_library "kernel32";
CreateEventW :: (security: *W.SECURITY_ATTRIBUTES, manual, initial: W.BOOL, name: *u16) -> W.HANDLE #foreign kernel32;
SetEvent :: (handle: W.HANDLE) -> W.BOOL #foreign kernel32;
WaitForSingleObject :: (handle: W.HANDLE, milliseconds: u32) -> u32 #foreign kernel32;
OpenProcess :: (access: u32, inherit: W.BOOL, pid: u32) -> W.HANDLE #foreign kernel32;

require :: (ok: bool, what: string) {
    if !ok {
        write_string(tprint("Process failed: %\n", what), to_standard_error = true);
        exit(1);
    }
}

child :: (args: [] string) -> s32 {
    if args[1] == "--sleep" {
        sleep_milliseconds(30000);
        return 2;
    }
    if args[1] == "--proxy" {
        bound: P.Process;
        require(P.create_process(*bound, args[0], "--sleep"), "spawn bound child");
        n: u32;
        require(W.WriteFile(W.GetStdHandle(W.STD_OUTPUT_HANDLE), *bound.pid, 4, *n) != .FALSE && n == 4, "send pid");
        byte: u8;
        W.ReadFile(W.GetStdHandle(W.STD_INPUT_HANDLE), *byte, 1, *n);
        // Intentionally exit without deinit or kill.
        return 0;
    }
    if args[1] == "--stdin" {
        unrelated: W.HANDLE;
        count: u32;
        require(W.ReadFile(W.GetStdHandle(W.STD_INPUT_HANDLE), *unrelated, 8, *count) != .FALSE && count == 8, "read handle value");
        SetEvent(unrelated);
        write_string("buffered");
        return 259; // STILL_ACTIVE is also a valid exit code.
    }
    require(args.count == 8 && args[1] == "--args", "argument count");
    require(args[2] == "" && args[3] == "a\tb" && args[4] == "end \\" && args[5] == "a\\\"b" && args[6] == "猫🙂", "argv bytes");
    cwd := get_working_directory();
    require(cwd == args[7], "working directory");
    free(cwd.data);
    block: [4096] u8;
    for * block it.* = 65;
    for 0..39 write_string(to_string(block.data, block.count));
    for * block it.* = 66;
    for 0..39 write_string(to_string(block.data, block.count), to_standard_error = true);
    return 17;
}

main :: () -> s32 {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count > 1 && args[1].count && args[1][0] == 45 return child(args);
    require(args.count == 2, "expected absolute working directory");
    image := args[0];
    command: [8] string = .[image, "--args", "", "a\tb", "end \\", "a\\\"b", "猫🙂", args[1]];
    result, output, errors, expired := P.run_command(..command, working_directory = args[1], capture_and_return_output = true, timeout_ms = 15000);
    require(!expired && result.type == .EXITED && result.exit_code == 17, "argv and exit status");
    require(output.count == 163840 && errors.count == 163840, "capture lengths");
    for output require(it == 65, "stdout bytes");
    for errors require(it == 66, "stderr bytes");
    free(output.data);
    free(errors.data);
    parsed := P.break_command_into_strings(P.get_quoted_command_string(command));
    require(parsed.count == command.count, "parsed count");
    for parsed require(it == command[it_index], "quoted argument round trip");
    P.free_parsed_command(parsed);

    proc: P.Process;
    require(!P.create_process(*proc, ".\\missing-process-test.exe"), "launch failure");
    require(W.GetLastError() == W.ERROR_FILE_NOT_FOUND, "native error");
    require(!P.create_process_from_command(*proc, ".\\missing-process-test.exe"), "command launch failure");
    require(W.GetLastError() == W.ERROR_FILE_NOT_FOUND, "native error after argument cleanup");
    malformed: [1] u8 = .[255];
    require(!P.create_process(*proc, image, to_string(malformed.data, 1)), "reject malformed UTF-8");
    require(W.GetLastError() == W.ERROR_NO_UNICODE_TRANSLATION, "UTF-8 conversion error");
    malformed[0] = 0;
    require(!P.create_process(*proc, image, to_string(malformed.data, 1)), "reject embedded NUL");
    require(W.GetLastError() == W.ERROR_INVALID_NAME, "NUL error");
    security: W.SECURITY_ATTRIBUTES;
    security.nLength = size_of(W.SECURITY_ATTRIBUTES);
    security.bInheritHandle = .TRUE;
    event := CreateEventW(*security, .TRUE, .FALSE, null);
    require(event != null, "unrelated inheritable event");
    defer W.CloseHandle(event);
    require(P.create_process(*proc, image, "--stdin", capture_and_return_output = true), "piped child");
    data: [] u8 = .{8, cast(*u8) *event};
    sent, bytes := P.write_to_process(*proc, data);
    require(sent && bytes == 8 && P.close_process_stdin(*proc), "write stdin");
    waited, status := P.get_process_result(*proc, S64_MAX);
    require(waited && status.type == .EXITED && status.exit_code == 259 && !proc.pid, "wait");
    require(WaitForSingleObject(event, 0) == 258, "only whitelisted handles inherited");
    require(!P.create_process(*proc, image, "--sleep"), "no reuse before draining");
    buf: [16] u8;
    ok, n := P.read_pipe(*proc.output, buf);
    require(ok && to_string(buf.data, n) == "buffered", "read after exit");
    P.deinit(*proc);

    require(P.create_process(*proc, image, "--proxy", capture_and_return_output = true), "reuse after deinit");
    pid: u32;
    pid_bytes: [] u8 = .{4, cast(*u8) *pid};
    read := P.read_process(*proc, pid_bytes, buf, 5000);
    require(read.status == .DATA && read.output_bytes == 4, "proxy ready");
    grandchild := OpenProcess(0x100000, .FALSE, pid); // SYNCHRONIZE
    require(grandchild != null && WaitForSingleObject(grandchild, 0) == 258, "live bound process");
    defer W.CloseHandle(grandchild);
    require(P.kill_process(*proc), "terminate proxy");
    waited, status = P.get_process_result(*proc, 5000);
    require(waited && status.type == .EXITED && !P.kill_process(*proc), "reap proxy once");
    require(WaitForSingleObject(grandchild, 5000) == 0, "parent-death job");
    P.deinit(*proc);
    result, output, errors, expired = P.run_command(image, "--sleep", capture_and_return_output = true, timeout_ms = 100);
    require(expired && result.type == .EXITED && result.exit_code == 1, "timeout and reap");
    return 0;
}

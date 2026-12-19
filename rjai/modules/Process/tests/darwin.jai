// Run on macOS with a normal PATH. Exit code identifies the failed check.
B :: #import "Basic";
P :: #import "Process";
D :: #import "Darwin";

main :: () -> s32 {
    child: P.Process;
    if P.create_process(*child, "/bin/sh", "-c", ":", kill_process_if_parent_exits = true) return 1;
    if D.errno() != D.ENOTSUP || child.pid != 0 return 2;
    // Darwin can report ENOENT rather than ENOTDIR below /dev/null.
    // Compare each failure to libSystem and poison errno before the wrapper.
    argv: [4] *u8;
    argv[0] = "/dev/null/missing";
    pid: s32;
    expected := D.posix_spawnp(*pid, argv[0], null, null, *argv[0], D._NSGetEnviron().*);
    if expected != D.ENOENT && expected != D.ENOTDIR return 22;
    D.__error().* = D.EBADF;
    if P.create_process(*child, "/dev/null/missing", capture_and_return_output = true) return 3;
    if cast(s32) D.errno() != expected || child.pid != 0 || child.input.handle >= 0 || child.output.handle >= 0 || child.error.handle >= 0 return 4;

    actions: D.posix_spawn_file_actions_t;
    if D.posix_spawn_file_actions_init(*actions) != 0 return 23;
    defer D.posix_spawn_file_actions_destroy(*actions);
    if D.posix_spawn_file_actions_addchdir_np(*actions, "/dev/null/missing") != 0 return 24;
    argv[0] = "/bin/sh";
    argv[1] = "-c";
    argv[2] = ":";
    expected = D.posix_spawnp(*pid, argv[0], *actions, null, *argv[0], D._NSGetEnviron().*);
    if expected != D.ENOENT && expected != D.ENOTDIR return 25;
    D.__error().* = D.EBADF;
    if P.create_process(*child, "/bin/sh", "-c", ":", working_directory = "/dev/null/missing") return 5;
    if cast(s32) D.errno() != expected || child.pid != 0 || child.input.handle >= 0 || child.output.handle >= 0 || child.error.handle >= 0 return 6;

    if P.create_process_from_command(*child, "/bin/sh", kill_process_if_parent_exits = true) return 20;
    if D.errno() != D.ENOTSUP || child.pid != 0 return 21;

    r, out, err, timed := P.run_command("sh", "-c", "pwd -P; printf '%s:%s' \"$1\" \"$2\"; printf bad >&2; exit 23", "sh", "", "a b$", working_directory = "/", capture_and_return_output = true, timeout_ms = 5000);
    if timed || r.type != .EXITED || r.exit_code != 23 || out != "/\n:a b$" || err != "bad" return 7;

    B.free(out.data);
    B.free(err.data);
    if !P.create_process_from_command(*child, "/bin/cat", capture_and_return_output = true) return 8;
    data: [4] u8 = .[65, 0, 66, 67];
    buf: [8] u8;
    errors: [8] u8;
    read := P.read_process(*child, buf, errors, 0);
    if read.status != .TIMED_OUT return 9;
    ok, n := P.write_to_process(*child, data);
    if !ok || n != 4 || !P.close_process_stdin(*child) return 10;
    waited, result := P.get_process_result(*child, 5000);
    if !waited || result.exit_code != 0 || child.pid != 0 return 11;
    if P.create_process(*child, "/bin/cat") return 12;
    read = P.read_process(*child, buf, errors, 5000);
    if read.output_bytes != 4 || buf[0] != 65 || buf[1] != 0 || buf[2] != 66 || buf[3] != 67 return 13;
    read = P.read_process(*child, buf, errors, 5000);
    if read.status != .END_OF_FILE return 14;
    P.deinit(*child);

    if !P.create_process(*child, "/bin/sh", "-c", ":") return 15;
    waited, result = P.get_process_result(*child, 5000);
    if !waited || result.exit_code != 0 return 16;
    ok, n = P.write_to_process(*child, data);
    if ok || n != 0 return 17;
    P.deinit(*child);

    r, out, err, timed = P.run_command("/bin/sh", "-c", "while :; do printf x; done", capture_and_return_output = true, timeout_ms = 40);
    if !timed || r.type != .SIGNALED || r.signal != D.SIGKILL return 18;
    if out.data B.free(out.data);
    if err.data B.free(err.data);
    status: s32;
    if D.waitpid(-1, *status, D.WNOHANG) != -1 || D.errno() != D.ECHILD return 19;
    return 0;
}

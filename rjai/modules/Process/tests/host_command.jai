// Cross-compile with a different target OS. Only the compiler host runs
// the child; the target receives a checked, pointer-free value.
B :: #import "Basic";
P :: #import "Process";
Platform :: #import "Platform";

capture_version :: () -> s32 {
    result: P.Process_Result;
    output, errors: string;
    expired: bool;
    #if Platform.HOST_OS == .WINDOWS {
        result, output, errors, expired = P.run_command("cmd.exe", "/d", "/c", "echo", "build17",
            capture_and_return_output = true, timeout_ms = 10000);
    } else {
        result, output, errors, expired = P.run_command("/bin/sh", "-c", "echo build17; printf warning >&2",
            capture_and_return_output = true, timeout_ms = 10000);
    }
    defer if output.data B.free(output.data);
    defer if errors.data B.free(errors.data);
    if expired || result.type != .EXITED || result.exit_code != 0 return -1;
    #if Platform.HOST_OS == .WINDOWS {
        if output != "build17\r\n" || errors.count return -2;
        result = P.run_command_line("cmd.exe /d /c exit 17", timeout_ms = 10000);
    } else {
        if output != "build17\n" || errors != "warning" return -2;
        result = P.run_command_line("/bin/sh -c 'exit 17'", timeout_ms = 10000);
    }
    if result.type != .EXITED return -3;
    return result.exit_code;
}

VERSION :: #run capture_version();
#assert VERSION == 17;
main :: () -> s32 { return VERSION - 17; }

// In a native development shell, compile link_input.c with clang-cl /c /MD,
// then pass the object and an absolute path for a new executable.
// This also exercises non-versioned library layouts without Visual Studio.
#import "Basic";
#import "Windows_Resources";
File :: #import "File";
Process :: #import "Process";

main :: () -> s32 {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 3 || File.file_exists(args[2]) return 1;
    linker := find_windows_linker(.LLD_LINK);
    if !linker return 2;
    defer free(linker);
    vc := find_windows_library_directory("vcruntime.lib");
    if !vc return 3;
    defer free(vc);
    um := find_windows_library_directory("kernel32.lib");
    if !um return 4;
    defer free(um);
    ucrt := find_windows_library_directory("ucrt.lib");
    if !ucrt return 5;
    defer free(ucrt);
    machine := ifx CPU == .ARM64 then "/machine:arm64" else "/machine:x64";
    status := Process.run_command(linker, args[1], machine,
        tprint("/out:%", args[2]), tprint("/libpath:%", vc),
        tprint("/libpath:%", um), tprint("/libpath:%", ucrt), "kernel32.lib", timeout_ms = 30000);
    if status.type != .EXITED || status.exit_code != 0 return 6;
    status = Process.run_command(args[2], timeout_ms = 30000);
    if status.type != .EXITED || status.exit_code != 42 return 7;
    return 0;
}

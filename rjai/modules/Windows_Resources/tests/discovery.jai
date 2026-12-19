// Additional test for hosts with MSVC and the Windows SDK installed.
#import "Basic";
#import "Windows_Resources";
File :: #import "File";
Process :: #import "Process";

main :: () -> s32 {
    lib, bin := find_visual_studio_in_a_ridiculous_garbage_way();
    kit, version := find_windows_kit_root();
    if !lib || !bin || !kit || !version return 1;
    if !File.file_exists(tprint("%\\msvcrt.lib", lib)) return 2;
    arch := ifx CPU == .ARM64 then "arm64" else "x64";
    if !File.file_exists(tprint("%1%2%3\\user32.lib", kit, "\\um\\", arch)) return 3;
    if !File.file_exists(tprint("%1%2%3\\libucrt.lib", kit, "\\ucrt\\", arch)) return 4;
    if kit.count < version.count return 5;
    if to_string(kit.data + (kit.count-version.count), version.count) != version return 6;
    selected := find_windows_linker();
    if !selected return 8;
    defer free(selected);
    if selected != tprint("%\\link.exe", bin) return 9;
    status := Process.run_command(tprint("%\\link.exe", bin), "/?", timeout_ms = 30000);
    if status.type != .EXITED || status.exit_code != 0 return 7;
    free(lib);
    free(bin);
    free(kit);
    free(version);
    return 0;
}

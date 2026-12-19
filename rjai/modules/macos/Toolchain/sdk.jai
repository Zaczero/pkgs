// Keep path syntax and environment access on the same side of #run.
#scope_module
#module_parameters(sdk_os := OS, sdk_cpu := CPU);
#import "Basic";
F :: #import "File";
S :: #import "String"(sdk_os);

#if sdk_os == .WINDOWS {
    Utf :: #import "Windows_Utf8";
    kernel32 :: #system_library "kernel32";
    GetEnvironmentVariableW :: (key: *u16, value: *u16, capacity: u32) -> u32 #foreign kernel32;

    selected_sdk :: () -> string {
        name, ok := Utf.utf8_to_wide("SDKROOT",, temp);
        if !ok return "";
        capacity := GetEnvironmentVariableW(name, null, 0);
        if !capacity return "";
        data := cast(*u16) talloc(cast(s64) capacity * 2);
        if !data return "";
        count := GetEnvironmentVariableW(name, data, capacity);
        if !count || count >= capacity return "";
        path, converted := Utf.wide_to_utf8(data, xx count, temp);
        if !converted return "";
        return path;
    }
} else {
    P :: #import "POSIX"(sdk_os, sdk_cpu);
    selected_sdk :: () -> string {
        return to_string(P.getenv("SDKROOT"));
    }
}

present :: (owned: string) -> bool {
    if !owned return false;
    defer free(owned.data);
    return F.file_exists(owned);
}

// Check the public headers generators use, not just the directory. Linking
// independently validates SDKSettings.json metadata and the library stubs.
checked_path :: (path: string) -> string, bool {
    if !S.is_absolute_path(path) return "", false;
    for path if !it return "", false;
    if !present(S.path_join(path, "SDKSettings.json")) return "", false;
    if !present(S.path_join(path, "usr/include/stdio.h")) return "", false;
    if !present(S.path_join(path, "System/Library/Frameworks/AppKit.framework/Headers/AppKit.h")) return "", false;
    result := copy_string(path);
    return result, result.count == path.count;
}

#scope_export
discover :: () -> string, bool {
    sdk := selected_sdk();
    if S.is_absolute_path(sdk) return checked_path(sdk);
    #if sdk_os == .MACOS {
        Process :: #import "Process";
        if !sdk sdk = "macosx";
        result, output, errors := Process.run_command("/usr/bin/xcrun", "--sdk", sdk, "--show-sdk-path",
            capture_and_return_output = true, print_captured_output = false);
        defer if output.data free(output.data);
        defer if errors.data free(errors.data);
        if result.type != .EXITED || result.exit_code != 0 return "", false;
        if S.ends_with(output, "\n") output.count -= 1;
        return checked_path(output);
    } else {
        return "", false;
    }
}

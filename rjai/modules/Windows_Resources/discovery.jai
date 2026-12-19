// Resolve native build paths, not the SDK for a cross-compilation target.
// A developer prompt selects its toolchain; otherwise consult the Visual Studio
// Installer and the Windows Kits registry. Each successful result is owned by
// context.allocator. An unavailable or incomplete pair returns two empty strings.
#scope_file
Process :: #import "Process";
Platform :: #import,file "../Platform/module.jai";

native_arch :: () -> string {
    cpu := ifx #compile_time then Platform.HOST_CPU else CPU;
    return ifx cpu == .ARM64 then "arm64" else "x64";
}

advapi32 :: #system_library "advapi32";
GetEnvironmentVariableW :: (key: *u16, value: *u16, capacity: u32) -> u32 #foreign kernel32;
RegGetValueW :: (root: *void, subkey: *u16, name: *u16, flags: u32, kind: *u32,
                 value: *void, size: *u32) -> s32 #foreign advapi32;

environment :: (key: string) -> string {
    name := utf8_to_wide(key,, temp);
    if !name return "";
    capacity := GetEnvironmentVariableW(name, null, 0);
    if capacity == 0 || capacity > 32768 return "";
    value := cast(*u16) alloc(cast(int) capacity * 2, temp);
    if !value return "";
    count := GetEnvironmentVariableW(name, value, capacity);
    if count == 0 || count >= capacity return "";
    text := wide_to_utf8(value, cast(s32) count,, temp);
    return text;
}

trim_end :: (text: string) -> string {
    result := text;
    while result.count > 0 {
        c := result[result.count-1];
        if c != 10 && c != 13 && c != 32 && c != 9 && c != 47 && c != 92 break;
        result.count -= 1;
    }
    return result;
}

owned_pair :: (first: string, second: string) -> string, string {
    if !first || !second return "", "";
    a := copy_string(first);
    b := copy_string(second);
    if a && b return a, b;
    free(a.data);
    free(b.data);
    return "", "";
}

installed_tools :: () -> string {
    program_files := trim_end(environment("ProgramFiles(x86)"));
    if !program_files return "";
    installer := tprint("%\\Microsoft Visual Studio\\Installer\\vswhere.exe", program_files);
    component := ifx native_arch() == "arm64" then "Microsoft.VisualStudio.Component.VC.Tools.ARM64"
        else "Microsoft.VisualStudio.Component.VC.Tools.x86.x64";
    result, output, errors, expired := Process.run_command(installer,
        "-latest", "-products", "*", "-requires", component,
        "-property", "installationPath", "-utf8", capture_and_return_output = true, timeout_ms = 30000);
    defer free(output.data);
    defer free(errors.data);
    if expired || result.type != .EXITED || result.exit_code != 0 return "";
    root := trim_end(output);
    if !root return "";
    path := tprint("%\\VC\\Auxiliary\\Build\\Microsoft.VCToolsVersion.default.txt", root);
    contents, ok := File.read_entire_file(path, log_errors = false, allocator = temp);
    if !ok return "";
    version := trim_end(contents);
    if !version return "";
    return tprint("%1%2%3", root, "\\VC\\Tools\\MSVC\\", version);
}

kit_location :: () -> string {
    configured := environment("WindowsSdkDir");
    if configured return trim_end(configured);
    key := utf8_to_wide("SOFTWARE\\Microsoft\\Windows Kits\\Installed Roots",, temp);
    name := utf8_to_wide("KitsRoot10",, temp);
    buffer := cast(*u16) alloc(65536, temp);
    if !key || !name || !buffer return "";
    HKEY_LOCAL_MACHINE :: cast(*void) 0xffffffff80000002;
    RRF_RT_REG_SZ :: 2;
    bytes: u32 = 65536;
    status := RegGetValueW(HKEY_LOCAL_MACHINE, key, name, RRF_RT_REG_SZ, null, buffer, *bytes);
    if status != 0 {
        W.SetLastError(cast(u32) status);
        return "";
    }
    if bytes < 4 || (bytes & 1) != 0 return "";
    path := wide_to_utf8(buffer, cast(s32) (bytes / 2 - 1),, temp);
    return trim_end(path);
}

// Four numeric components, not directory enumeration or lexical order.
kit_version :: (name: string) -> u64, bool {
    version: u64;
    field := 0;
    digits := 0;
    part := 0;
    for name {
        if it == 46 {
            if digits == 0 || field == 3 return 0, false;
            version = (version << 16) | cast(u64) part;
            part = 0;
            digits = 0;
            field += 1;
        } else {
            if it < 48 || it > 57 return 0, false;
            part = part * 10 + cast(int) it - 48;
            if part > 65535 return 0, false;
            digits += 1;
        }
    }
    return (version << 16) | cast(u64) part, field == 3 && digits > 0;
}

has_kit :: (path: string) -> bool {
    arch := native_arch();
    return File.file_exists(tprint("%1%2%3\\kernel32.lib", path, "\\um\\", arch)) &&
           File.file_exists(tprint("%1%2%3\\ucrt.lib", path, "\\ucrt\\", arch));
}

#scope_export

// Return the native library directory and the directory containing link.exe.
find_visual_studio_in_a_ridiculous_garbage_way :: () -> string, string {
    tools := trim_end(environment("VCToolsInstallDir"));
    if !tools tools = installed_tools();
    if !tools return "", "";
    arch := native_arch();
    lib := tprint("%1%2%3", tools, "\\lib\\", arch);
    bin := tprint("%1\\bin\\Host%2%3%2", tools, arch, "\\");
    if !File.file_exists(tprint("%\\vcruntime.lib", lib)) ||
       !File.file_exists(tprint("%\\link.exe", bin)) return "", "";
    return owned_pair(lib, bin);
}

// Return ...\Lib\<version> (no trailing slash) and the version component.
find_windows_kit_root :: () -> string, string {
    root := kit_location();
    if !root return "", "";
    selected := trim_end(environment("WindowsSDKVersion"));
    if selected {
        _, valid := kit_version(selected);
        path := tprint("%1%2%3", root, "\\Lib\\", selected);
        if !valid || !has_kit(path) return "", "";
        return owned_pair(path, selected);
    }
    pattern := utf8_to_wide(tprint("%\\Lib\\*", root),, temp);
    if !pattern return "", "";
    data: W.WIN32_FIND_DATAW;
    search := W.FindFirstFileW(pattern, *data);
    if search == W.INVALID_HANDLE_VALUE return "", "";
    best: u64;
    found: string;
    while true {
        if (data.dwFileAttributes & W.FILE_ATTRIBUTE_DIRECTORY) != 0 {
            name := wide_to_utf8(data.cFileName.data,, temp);
            number, ok := kit_version(name);
            if ok && number > best {
                candidate := tprint("%1%2%3", root, "\\Lib\\", name);
                if has_kit(candidate) {
                    best = number;
                    found = candidate;
                    selected = name;
                }
            }
        }
        if W.FindNextFileW(search, *data) == .FALSE break;
    }
    reason := W.GetLastError();
    W.FindClose(search);
    if reason != W.ERROR_NO_MORE_FILES {
        W.SetLastError(reason);
        return "", "";
    }
    return owned_pair(found, selected);
}

#scope_file
Paths :: #import "String";

// Search only declared absolute directories. In particular, never let an
// empty PATH component implicitly select an executable in the build tree.
search_environment :: (key: string, filename: string, directory_only: bool) -> string {
    list := environment(key);
    if !list return "";
    start := 0;
    quoted := false;
    for i: 0..list.count {
        if i < list.count {
            if list[i] == 34 quoted = !quoted;
            if quoted || list[i] != 59 continue;
        }
        dir := to_string(list.data + start, i - start);
        start = i + 1;
        if dir.count >= 2 && dir[0] == 34 && dir[dir.count-1] == 34 {
            dir = to_string(dir.data + 1, dir.count - 2);
        }
        if !Paths.is_absolute_path(dir) continue;
        path := Paths.path_join(dir, filename, separator = 92);
        if !path {
            W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
            return "";
        }
        wide := utf8_to_wide(path,, temp);
        if !wide {
            reason := W.GetLastError();
            free(path);
            W.SetLastError(reason);
            return "";
        }
        attributes := W.GetFileAttributesW(wide);
        if attributes == W.INVALID_FILE_ATTRIBUTES {
            reason := W.GetLastError();
            free(path);
            if reason == W.ERROR_FILE_NOT_FOUND || reason == W.ERROR_PATH_NOT_FOUND continue;
            W.SetLastError(reason);
            return "";
        }
        if (attributes & W.FILE_ATTRIBUTE_DIRECTORY) != 0 {
            free(path);
            continue;
        }
        if !directory_only return path;
        free(path);
        result := copy_string(dir);
        if !result W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return result;
    }
    W.SetLastError(W.ERROR_FILE_NOT_FOUND);
    return "";
}

#scope_export

Windows_Linker :: enum {
    MSVC;
    LLD_LINK;
}

// Full executable path for Process.run_command, or empty. No substitution:
// link.exe must come from the VC toolset (PATH may contain Unix link.exe).
// LLD is selected explicitly from absolute PATH entries. Both inherit LIB;
// neither result implies an SDK is installed. Free the result with Basic.free.
find_windows_linker :: (linker: Windows_Linker = .MSVC) -> string {
    if linker == .LLD_LINK return search_environment("PATH", "lld-link.exe", false);
    if linker != .MSVC return "";
    lib, bin := find_visual_studio_in_a_ridiculous_garbage_way();
    if !bin return "";
    defer free(lib);
    defer free(bin);
    return Paths.path_join(bin, "link.exe", separator = 92);
}

// For explicit /libpath arguments without assuming a shared SDK root.
// First absolute LIB directory containing the requested filename, or empty.
// The development shell selects the architecture. Free with Basic.free.
find_windows_library_directory :: (filename: string) -> string {
    if !filename || filename == "." || filename == ".." return "";
    for filename if it == 0 || it == 47 || it == 58 || it == 92 return "";
    return search_environment("LIB", filename, true);
}

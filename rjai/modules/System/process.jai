// Select the executing process's ABI before calling any OS API. The
// default instance uses the target's ordinary POSIX declarations.
#module_parameters(process_os := OS, process_cpu := CPU);
#import "Basic";

#scope_file
#if process_os == .MACOS {
    libSystem :: #system_library "System";
    _NSGetExecutablePath :: (buffer: *u8, size: *u32) -> s32 #foreign libSystem;
}

#if process_os == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    advapi32 :: #system_library "advapi32";
    GetActiveProcessorCount :: (group: u16) -> u32 #foreign kernel32;
    GetEnvironmentVariableW :: (key: *u16, value: *u16, capacity: u32) -> u32 #foreign kernel32;
    GetUserNameW :: (buffer: *u16, size: *u32) -> s32 #foreign advapi32;
    Utf :: #import "Windows_Utf8";
} else {
    Basic :: #import "Basic";
    #if process_os == OS && process_cpu == CPU {
        #import "POSIX";
    } else {
        #import "POSIX"(process_os, process_cpu);
    }
}

#scope_export
#if process_os == .WINDOWS {
Error_Number :: u32;
#load "windows.jai";
#load "../Basic/windows_path.jai";

get_path_of_running_executable :: () -> string {
    return windows_path(true);
}

get_number_of_processors :: () -> s64 {
    ALL_PROCESSOR_GROUPS :: 0xffff;
    return GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
}

get_username :: () -> string, bool {
    // UNLEN + terminator; success count includes the terminator.
    buffer: [257]u16;
    count: u32 = xx buffer.count;
    if !GetUserNameW(buffer.data, *count) return "", false;
    return Utf.wide_to_utf8(buffer.data, cast(s32) count - 1);
}

get_home_directory :: () -> string, bool {
    key := Utf.utf8_to_wide("USERPROFILE",, temp);
    if !key return "", false;
    capacity := GetEnvironmentVariableW(key, null, 0);
    if capacity <= 1 || capacity > 32768 return "", false;
    buffer := cast(*u16) alloc(cast(int) capacity * 2, temp);
    if !buffer return "", false;
    count := GetEnvironmentVariableW(key, buffer, capacity);
    if !count || count >= capacity return "", false;
    return Utf.wide_to_utf8(buffer, xx count);
}
} else {
Error_Number :: s32;

get_error_value :: () -> OS_Error_Code {
    return errno();
}

// Accept both OS_Error_Code and raw C error numbers.
get_error_string :: (error_code: Error_Number) -> string {
    return copy_string(to_string(strerror(error_code)));
}

get_path_of_running_executable :: () -> string {
    capacity := 256;
    while true {
        buffer := cast(*u8) alloc(capacity);
        if buffer == null return "";
        #if process_os == .MACOS {
            // Return dyld's path (possibly a symlink). On failure dyld
            // supplies the required size, which can exceed MAXPATHLEN.
            needed := cast(u32) capacity;
            if _NSGetExecutablePath(buffer, *needed) == 0 return to_string(buffer);
            Basic.free(buffer);
            if needed <= capacity return "";
            capacity = needed;
        } else {
            count := readlink("/proc/self/exe", buffer, xx capacity);
            if count >= 0 && count < capacity return to_string(buffer, count);
            error := errno();
            Basic.free(buffer);
            if count < 0 {
                __errno_location().* = error;
                return "";
            }
            capacity *= 2;
        }
    }
}

get_number_of_processors :: () -> s64 {
    count := sysconf(_SC_NPROCESSORS_ONLN);
    if count < 1 return 1;
    return count;
}

get_home_directory :: () -> string, bool {
    home := getenv("HOME");
    if !home || !home[0] return "", false;
    copy := copy_string(to_string(home));
    return copy, copy.count > 0;
}

// The login name, then $USER, then $LOGNAME: the first that is not empty.
get_username :: () -> string, bool {
    buffer: [256] u8;
    name: *u8;
    if getlogin_r(buffer.data, xx buffer.count) == 0 name = buffer.data;
    if name == null || name[0] == 0 name = getenv("USER");
    if name == null || name[0] == 0 name = getenv("LOGNAME");
    if name == null || name[0] == 0 return "", false;
    copy := copy_string(to_string(name));
    return copy, copy.count > 0;
}
}

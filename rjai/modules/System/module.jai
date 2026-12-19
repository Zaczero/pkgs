#import "Basic";

#scope_file

#if OS == .LINUX || OS == .MACOS { #import "POSIX"; }
#if CPU == .X64 { Machine :: #import "Machine_X64"; }

#if OS != .WASM {
    Platform :: #import,file "../Platform/module.jai";
    Target :: #import,file "process.jai";
}

#scope_export

#if CPU == .X64 {
    read_cpu_counter :: Machine.rdtsc;
} else #if OS == .WINDOWS {
    // Basic's monotonic clock uses QueryPerformanceCounter on Windows.
    read_cpu_counter :: () -> u64 #no_context {
        return cast(u64) (get_time() * 1.0e9);
    }
} else #if OS == .LINUX || OS == .MACOS {
    // Targets without a TSC return monotonic nanoseconds instead.
    read_cpu_counter :: () -> u64 #no_context {
        now: timespec;
        if clock_gettime(.CLOCK_MONOTONIC, *now) != 0 return 0;
        return cast(u64) now.tv_sec * 1_000_000_000 + cast(u64) now.tv_nsec;
    }
}

// Every string System returns is allocated with the context allocator
// and owned by the caller; an empty result owns nothing.
// get_home_directory reads HOME (USERPROFILE on Windows) without checking
// the filesystem. Missing or empty values return "", false.
#if OS != .WASM {
    #if Platform.IS_CROSS {
        get_path_of_running_executable :: () -> string {
            if #compile_time {
                Host :: #import,file "process.jai"(Platform.HOST_OS, Platform.HOST_CPU);
                return Host.get_path_of_running_executable();
            } else {
                return Target.get_path_of_running_executable();
            }
        }
        get_number_of_processors :: () -> s64 {
            if #compile_time {
                Host :: #import,file "process.jai"(Platform.HOST_OS, Platform.HOST_CPU);
                return Host.get_number_of_processors();
            } else {
                return Target.get_number_of_processors();
            }
        }
        get_username :: () -> string, bool {
            if #compile_time {
                Host :: #import,file "process.jai"(Platform.HOST_OS, Platform.HOST_CPU);
                return Host.get_username();
            } else {
                return Target.get_username();
            }
        }
        get_home_directory :: () -> string, bool {
            if #compile_time {
                Host :: #import,file "process.jai"(Platform.HOST_OS, Platform.HOST_CPU);
                return Host.get_home_directory();
            } else {
                return Target.get_home_directory();
            }
        }
    } else {
        get_path_of_running_executable :: Target.get_path_of_running_executable;
        get_number_of_processors :: Target.get_number_of_processors;
        get_username :: Target.get_username;
        get_home_directory :: Target.get_home_directory;
    }
}

// Keep the workspace's declared 32-bit type, even in a build helper.
// A code describes the system that produced it; format it in the same stage.
#if OS != .WASM {
    #if OS == .WINDOWS { OS_Error_Code :: Target.OS_Error_Code; }
    #if OS != Platform.HOST_OS {
        get_error_value :: () -> OS_Error_Code {
            if #compile_time {
                Host :: #import,file "process.jai"(Platform.HOST_OS, Platform.HOST_CPU);
                return cast,no_check(OS_Error_Code) Host.get_error_value();
            } else {
                return Target.get_error_value();
            }
        }
        get_error_string :: (error_code: Target.Error_Number) -> string {
            if #compile_time {
                Host :: #import,file "process.jai"(Platform.HOST_OS, Platform.HOST_CPU);
                return Host.get_error_string(cast,no_check(Host.Error_Number) error_code);
            } else {
                return Target.get_error_string(error_code);
            }
        }
    } else {
        get_error_value :: Target.get_error_value;
        get_error_string :: Target.get_error_string;
    }

    get_error_value_and_string :: () -> OS_Error_Code, string {
        code := get_error_value();
        return code, get_error_string(code);
    }
}

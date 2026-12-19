// Cross-compile directly, not just via a native build metaprogram. Demand
// the same helper during compilation and from the target entry point.
#import "Basic";
System :: #import "System";
File :: #import "File";

#if OS == .WINDOWS {
    Utf :: #import "Windows_Utf8";
    kernel32 :: #system_library "kernel32";
    SetEnvironmentVariableW :: (key: *u16, value: *u16) -> s32 #foreign kernel32;
}

check_process :: () -> s32 {
    path := System.get_path_of_running_executable();
    defer free(path);
    if !path return 1;
    for path { if !it return 2; }
    if System.get_number_of_processors() < 1 return 3;
    name, ok := System.get_username();
    defer free(name);
    if ok != (name.count > 0) return 4;
    home, has_home := System.get_home_directory();
    defer free(home);
    if has_home != (home.count > 0) return 8;
    // A name containing NUL is rejected by the executing platform's path
    // conversion before opening a file. The two error domains differ.
    data, opened := File.read_entire_file("bad\0name", log_errors = false);
    error, message := System.get_error_value_and_string();
    defer free(message);
    if opened || data.count != 0 || !message return 5;
    Platform :: #import "Platform";
    windows := ifx #compile_time then Platform.HOST_OS == .WINDOWS else OS == .WINDOWS;
    if windows {
        if error != 123 return 6; // ERROR_INVALID_NAME
    } else {
        if error != 22 return 7; // EINVAL
    }
    return 0;
}

host_status :: #run check_process();
#assert host_status == 0;
main :: () -> s32 {
    #if OS == .WINDOWS {
        key := Utf.utf8_to_wide("USERPROFILE",, temp);
        value := Utf.utf8_to_wide("C:/Users/test é",, temp);
        if !key || !value || !SetEnvironmentVariableW(key, value) return 9;
        home, found := System.get_home_directory();
        defer free(home);
        if !SetEnvironmentVariableW(key, null) return 12;
        missing, present := System.get_home_directory();
        if present || missing return 13;
        if !found || home != "C:/Users/test é" return 14;
    } else {
        P :: #import "POSIX";
        if P.setenv("HOME", "/home/test é", 1) != 0 return 9;
        home, found := System.get_home_directory();
        defer free(home);
        if P.setenv("HOME", "", 1) != 0 return 10;
        empty, ok := System.get_home_directory();
        if ok || empty return 11;
        if P.unsetenv("HOME") != 0 return 12;
        missing, present := System.get_home_directory();
        if present || missing return 13;
        if !found || home != "/home/test é" return 14;
    }
    return check_process();
}

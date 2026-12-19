// Native parser DLL and launcher identity. No changes to the process-wide
// search path, and no implicit current-directory search for code.
#scope_file
W :: #import "Windows";
Utf :: #import "Windows_Utf8";
kernel32 :: #system_library "kernel32";
GetEnvironmentVariableW :: (key: *u16, value: *u16, capacity: u32) -> u32 #foreign kernel32;
LoadLibraryExW :: (name: *u16, file: *void, flags: u32) -> *void #foreign kernel32;
LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR :: 0x100;
LOAD_LIBRARY_SEARCH_SYSTEM32 :: 0x800;
ERROR_ENVVAR_NOT_FOUND :: 203;

PROCESSENTRY32W :: struct {
    dwSize, cntUsage, th32ProcessID: u32;
    th32DefaultHeapID: u64;
    th32ModuleID, cntThreads, th32ParentProcessID: u32;
    pcPriClassBase: s32;
    dwFlags: u32;
    szExeFile: [260] u16;
}
#assert size_of(PROCESSENTRY32W) == 568;
TH32CS_SNAPPROCESS :: 2;
CreateToolhelp32Snapshot :: (flags: u32, pid: u32) -> W.HANDLE #foreign kernel32;
Process32FirstW :: (snapshot: W.HANDLE, entry: *PROCESSENTRY32W) -> s32 #foreign kernel32;
Process32NextW :: (snapshot: W.HANDLE, entry: *PROCESSENTRY32W) -> s32 #foreign kernel32;

parent_pid :: () -> u32 {
    snapshot := CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
    if snapshot == W.INVALID_HANDLE_VALUE return 0;
    defer W.CloseHandle(snapshot);
    pid := W.GetCurrentProcessId();
    entry: PROCESSENTRY32W;
    entry.dwSize = size_of(PROCESSENTRY32W);
    more := Process32FirstW(snapshot, *entry);
    while more {
        if entry.th32ProcessID == pid return entry.th32ParentProcessID;
        more = Process32NextW(snapshot, *entry);
    }
    return 0;
}

#scope_module
Parser_Win :: #import "Windows";
GetProcAddress :: (module: *void, symbol: *u8) -> *void #foreign kernel32;
FreeLibrary :: (module: *void) -> s32 #foreign kernel32;

parser_origin_prefix :: () -> string {
    parent := parent_pid();
    if !parent return "";
    image := Parser_System.get_path_of_running_executable();
    if !image return "";
    defer free(image.data);
    fd := open_file_descriptor(image, W.FILE_READ_ATTRIBUTES, W.OPEN_EXISTING, log_errors = false);
    if fd == null return "";
    defer W.CloseHandle(fd);
    info: W.BY_HANDLE_FILE_INFORMATION;
    if W.GetFileInformationByHandle(fd, *info) == .FALSE return "";
    index := (cast(u64) info.nFileIndexHigh << 32) | cast(u64) info.nFileIndexLow;
    return tprint("%:0:%:%:", parent, info.dwVolumeSerialNumber, index);
}

parser_environment :: (key: string) -> string, bool {
    name, ok := Utf.utf8_to_wide(key,, temp);
    if !ok return "", false;
    W.SetLastError(0);
    capacity := GetEnvironmentVariableW(name, null, 0);
    if !capacity {
        error := W.GetLastError();
        return "", error == 0 || error == ERROR_ENVVAR_NOT_FOUND;
    }
    data := cast(*u16) talloc(cast(s64) capacity * 2);
    if !data {
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return "", false;
    }
    W.SetLastError(0);
    count := GetEnvironmentVariableW(name, data, capacity);
    if !count return "", W.GetLastError() == 0;
    if count >= capacity {
        W.SetLastError(W.ERROR_INSUFFICIENT_BUFFER);
        return "", false;
    }
    return Utf.wide_to_utf8(data, xx count, temp);
}

parser_path_attributes :: (path: string) -> u32 {
    name, ok := Utf.utf8_to_wide(path,, temp);
    if !ok return W.INVALID_FILE_ATTRIBUTES;
    return W.GetFileAttributesW(name);
}

open_parser_dll :: (path: string) -> *void {
    absolute := windows_full_path(path);
    if !absolute return null;
    wide, ok := Utf.utf8_to_wide(absolute,, temp);
    if !ok return null;
    return LoadLibraryExW(wide, null, LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32);
}

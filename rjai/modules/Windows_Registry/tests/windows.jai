// Native Windows. Never write to or delete an existing key.
#import "Basic";
#import "Windows_Registry";
#import "Windows_Utf8";
W :: #import "Windows";

advapi32 :: #system_library "advapi32";
RegCreateKeyExW :: (parent: HKEY, path: *u16, reserved: u32, class_name: *u16, options: u32, access: u32, security: *W.SECURITY_ATTRIBUTES, key: *HKEY, disposition: *u32) -> s32 #foreign advapi32;
RegOpenKeyExW :: (parent: HKEY, path: *u16, options: u32, access: u32, key: *HKEY) -> s32 #foreign advapi32;
RegSetValueExW :: (key: HKEY, name: *u16, reserved: u32, kind: u32, data: *u8, bytes: u32) -> s32 #foreign advapi32;
RegCloseKey :: (key: HKEY) -> s32 #foreign advapi32;
RegDeleteKeyW :: (key: HKEY, path: *u16) -> s32 #foreign advapi32;
REG_OPTION_VOLATILE :: 1;
REG_CREATED_NEW_KEY :: 1;
REG_SZ :: 1;
KEY_QUERY_VALUE :: 1;
KEY_SET_VALUE :: 2;
ERROR_MORE_DATA :: 234;

round_trip :: (key: HKEY) -> bool {
    name, named, _ := utf8_to_wide("名前");
    if !named return false;
    defer free(name);
    text := "café 🎵";
    wide, encoded, units := utf8_to_wide(text);
    if !encoded return false;
    defer free(wide);

    size: u32;
    if RegGetValueW(key, null, name, RRF_RT_REG_SZ, null, null, *size) != W.ERROR_FILE_NOT_FOUND return false;
    expected := cast(u32) ((units + 1) * 2);
    if RegSetValueExW(key, name, 0, REG_SZ, cast(*u8) wide, expected) != 0 return false;
    capacity: u32;
    if RegGetValueW(key, null, name, RRF_RT_REG_SZ, null, null, *capacity) != 0 return false;
    if capacity < expected || (capacity & 1) != 0 return false;
    buffer := cast(*u16) alloc(cast(int) capacity);
    if !buffer return false;
    defer free(buffer);

    size = 2;
    if RegGetValueW(key, null, name, RRF_RT_REG_SZ, null, buffer, *size) != ERROR_MORE_DATA return false;
    size = capacity;
    buffer[units] = 1; // The read must actually supply the terminator.
    kind: u32;
    if RegGetValueW(key, null, name, RRF_RT_REG_SZ, *kind, buffer, *size) != 0 return false;
    if kind != REG_SZ || size != expected || buffer[units] != 0 return false;
    actual, decoded := wide_to_utf8(buffer, units);
    if !decoded return false;
    defer free(actual.data);
    return actual == text;
}

main :: () {
    roots: []HKEY = .[HKEY_CURRENT_USER, HKEY_LOCAL_MACHINE];
    system_key: string = "SOFTWARE\\Microsoft\\Windows NT\\CurrentVersion\0";
    field: string = "CurrentBuildNumber\0";
    build: [64]u8;
    bytes: W.DWORD = cast(u32) build.count;
    status := RegGetValueA(roots[1], system_key.data, field.data, RRF_RT_REG_SZ | RRF_SUBKEY_WOW6464KEY, null, build.data, *bytes);
    if status != 0 || bytes < 2 || bytes > 64 || build[bytes - 1] != 0 exit(1);
    invalid: u32 = RRF_RT_REG_SZ | RRF_SUBKEY_WOW6464KEY | RRF_SUBKEY_WOW6432KEY;
    if RegGetValueA(roots[1], system_key.data, field.data, invalid, null, null, *bytes) != W.ERROR_INVALID_PARAMETER exit(2);

    path, ok, _ := utf8_to_wide(tprint("Jai-Registry-検査-%", W.GetCurrentProcessId()));
    if !ok exit(3);
    key: HKEY;
    disposition: u32;
    created := RegCreateKeyExW(roots[0], path, 0, null, REG_OPTION_VOLATILE, KEY_QUERY_VALUE | KEY_SET_VALUE, null, *key, *disposition);
    if created != 0 { free(path); exit(4); }
    if disposition != REG_CREATED_NEW_KEY {
        RegCloseKey(key);
        free(path);
        exit(5);
    }
    passed := round_trip(key);
    closed := RegCloseKey(key);
    deleted := RegDeleteKeyW(roots[0], path);
    remaining: HKEY;
    status = RegOpenKeyExW(roots[0], path, 0, KEY_QUERY_VALUE, *remaining);
    free(path);
    if status == 0 RegCloseKey(remaining);
    if closed != 0 || deleted != 0 || status != W.ERROR_FILE_NOT_FOUND exit(6);
    if !passed exit(7);
}

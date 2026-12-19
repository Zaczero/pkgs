// Run as a native Windows executable with the default runtime.
#import "Basic";
#import "Windows_Utf8";
W :: #import "Windows";

#assert size_of(W.FILETIME) == 8 && align_of(W.FILETIME) == 4;
#assert size_of(W.LARGE_INTEGER) == 8 && align_of(W.LARGE_INTEGER) == 8;
#assert size_of(W.OVERLAPPED) == 32 && align_of(W.OVERLAPPED) == 8;
#assert size_of(W.MSG) == 48 && align_of(W.MSG) == 8;
#assert size_of(W.OPENFILENAMEW) == 152 && align_of(W.OPENFILENAMEW) == 8;
#assert size_of(W.WNDCLASSEXW) == 80 && align_of(W.WNDCLASSEXW) == 8;
#assert size_of(W.FILE_NOTIFY_INFORMATION) == 16 && align_of(W.FILE_NOTIFY_INFORMATION) == 4;
#assert size_of(W.WIN32_FIND_DATAW) == 592 && align_of(W.WIN32_FIND_DATAW) == 4;
#assert size_of(W.SECURITY_ATTRIBUTES) == 24 && align_of(W.SECURITY_ATTRIBUTES) == 8;
#assert size_of(W.BY_HANDLE_FILE_INFORMATION) == 52 && align_of(W.BY_HANDLE_FILE_INFORMATION) == 4;

require :: (ok: bool, what: string) {
    if !ok {
        print("Windows: % failed\n", what);
        exit(1);
    }
}

// Cleanup may itself call Win32. The conversion error must survive it.
tracked :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    count := cast(*int) data;
    if mode == .ALLOCATE count.* += 1;
    if mode == .FREE count.* -= 1;
    result := default_allocator_proc(mode, size, old_size, old_memory, null);
    W.SetLastError(W.ERROR_ACCESS_DENIED);
    return result;
}

main :: () {
    request: W.OVERLAPPED;
    msg: W.MSG;
    entry: W.FILE_NOTIFY_INFORMATION;
    require(cast(u64) *request.hEvent - cast(u64) *request == 24, "OVERLAPPED.hEvent offset");
    require(cast(u64) *msg.pt - cast(u64) *msg == 36, "MSG.pt offset");
    require(cast(u64) *entry.FileName - cast(u64) *entry == 12, "FILE_NOTIFY_INFORMATION.FileName offset");

    text := "é中🙂";
    p, ok, n := utf8_to_wide(text,, allocator = temp);
    require(ok && n == 4 && p[2] == 0xd83d && p[3] == 0xde42 && p[4] == 0, "surrogate pair and terminator");
    back, decoded := wide_to_utf8(p, n,, temp);
    require(decoded && back == text, "counted round trip");
    terminated, valid := wide_to_utf8(p,, temp);
    require(valid && terminated == text, "terminated round trip");
    empty, converted, units := utf8_to_wide("",, temp);
    require(converted && units == 0 && empty[0] == 0, "empty argument");
    invalid, accepted := utf8_to_wide("a\0b",, temp);
    require(!accepted && invalid == null && W.GetLastError() == W.ERROR_INVALID_NAME, "embedded NUL in path");
    multi, encoded := utf8_to_wide("a\0b", 3,, temp);
    require(encoded, "counted NUL encoding");
    counted, complete := wide_to_utf8(multi, 3,, temp);
    require(complete && counted == "a\0b", "counted NUL decoding");
    split, paired := wide_to_utf8(p, 3,, temp);
    require(!paired && !split && W.GetLastError() == W.ERROR_NO_UNICODE_TRANSLATION, "unpaired UTF-16 surrogate");

    live: int;
    owner := Allocator.{tracked, *live};
    bad, success := utf8_to_wide("é", 1,, owner);
    require(!success && bad == null && W.GetLastError() == W.ERROR_NO_UNICODE_TRANSLATION, "incomplete UTF-8");
    require(live == 0, "failure cleanup");
    owned, copied := wide_to_utf8(p,, owner);
    require(copied && owned == text && live == 1, "allocator override");
    free(owned, owner);
    require(live == 0, "allocator release");

    // Reopen this executable using the actual SDK name, not a narrow alias.
    buffer := cast(*u16) alloc(32768 * size_of(u16), temp);
    require(buffer != null, "path buffer");
    length := W.GetModuleFileNameW(null, buffer, 32768);
    require(length > 0 && length < 32768, "GetModuleFileNameW");
    name, got_name := wide_to_utf8(buffer, cast(s32) length,, temp);
    require(got_name, "module name");
    path, got_path := utf8_to_wide(name,, temp);
    require(got_path, "module path");
    file := W.CreateFileW(path, W.GENERIC_READ, W.FILE_SHARE_READ | W.FILE_SHARE_DELETE, null, W.OPEN_EXISTING, 0, null);
    require(file != W.INVALID_HANDLE_VALUE, "CreateFileW");
    header: [2] u8;
    read: W.DWORD;
    status := W.ReadFile(file, header.data, 2, *read);
    closed := W.CloseHandle(file);
    require(closed != .FALSE, "CloseHandle");
    require(status != .FALSE && read == 2 && header[0] == 77 && header[1] == 90, "ReadFile MZ");
    print("Windows wide paths OK\n");
}

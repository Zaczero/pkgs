// Own the temporary UTF-16 buffer, preserving the provider's error over
// cleanup. Only the converted UTF-8 bytes transfer to the caller.
#scope_module
windows_path :: ($EXECUTABLE: bool) -> string {
    Win :: #import "Windows";
    Utf :: #import "Windows_Utf8";
    capacity: u32 = 256;
    while true {
        wide := cast(*u16) alloc(cast(s64) capacity * 2);
        if !wide {
            Win.SetLastError(Win.ERROR_NOT_ENOUGH_MEMORY);
            return "";
        }
        count: u32;
        #if EXECUTABLE {
            count = Win.GetModuleFileNameW(cast(Win.HMODULE) 0, wide, capacity);
        } else {
            count = Win.GetCurrentDirectoryW(capacity, wide);
        }
        if count >= capacity {
            free(wide);
            // GetModuleFileNameW returns capacity on truncation. For the
            // working directory we get the required size including NUL.
            if count == capacity capacity *= 2;
            else capacity = count;
            continue;
        }
        result: string;
        ok: bool;
        if count result, ok = Utf.wide_to_utf8(wide, xx count);
        error := Win.GetLastError();
        free(wide);
        if !ok Win.SetLastError(error);
        return result;
    }
}

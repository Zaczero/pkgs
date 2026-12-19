// Synchronous, non-inheritable Win32 file handles. Allow concurrent readers,
// writers and renames; never grant a sharing exception on a denied open.
#scope_file
#import "Basic";
W :: #import "Windows";
Utf :: #import "Windows_Utf8";

// A single request takes a DWORD, independent of the 64-bit cursor.
request_size :: (count: s64) -> u32 {
    if count > 0xffff_ffff return 0xffff_ffff;
    return cast(u32) count;
}

#scope_module
// FILETIME counts 100 ns from 1601. Split first; total nanoseconds
// overflow s64 even for contemporary timestamps measured from 1601.
file_time_to_apollo :: (ticks: u64) -> Apollo_Time {
    unix := cast(s64) (ticks / 10_000_000) - 11_644_473_600;
    nanos := cast(s64) (ticks % 10_000_000) * 100;
    return seconds_to_apollo(unix + APOLLO_EPOCH_UNIX_SECONDS) + nanoseconds_to_apollo(nanos);
}


open_wide_file_descriptor :: (name: *u16, access: u32, disposition: u32, flags: u32) -> W.HANDLE {
    share: u32 = W.FILE_SHARE_READ | W.FILE_SHARE_WRITE | W.FILE_SHARE_DELETE;
    fd := W.CreateFileW(name, access, share, null, disposition, flags, null);
    if fd == W.INVALID_HANDLE_VALUE return null;
    return fd;
}

// Transfer the handle to the caller, or return null and preserve GetLastError.
open_file_descriptor :: (path: string, access: u32, disposition: u32, flags: u32 = 0, log_errors := true) -> W.HANDLE {
    name, ok := Utf.utf8_to_wide(path,, temp);
    if ok {
        fd := open_wide_file_descriptor(name, access, disposition, flags);
        if fd != null return fd;
    }
    error := W.GetLastError();
    if log_errors log_error("Could not open file \"%\": Windows error %", path, error);
    W.SetLastError(error);
    return null;
}

// Consume the handle exactly once. Preserve an earlier failure over close.
close_file_descriptor :: (fd: W.HANDLE, success: bool) -> bool {
    if success return W.CloseHandle(fd) != .FALSE;
    error := W.GetLastError();
    W.CloseHandle(fd);
    W.SetLastError(error);
    return false;
}

// A single read may be short. Zero means EOF, -1 indicates an error.
read_from_descriptor :: (fd: W.HANDLE, data: *u8, count: s64) -> s64 {
    got: u32;
    if W.ReadFile(fd, data, request_size(count), *got, null) == .FALSE {
        if W.GetLastError() == W.ERROR_HANDLE_EOF return 0;
        return -1;
    }
    return cast(s64) got;
}

// A failure can leave a prefix written. Never spin on a zero-byte write.
write_all_to_descriptor :: (fd: W.HANDLE, data: *void, count: s64) -> bool {
    if count < 0 || (count > 0 && !data) {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return false;
    }
    total: s64;
    while total < count {
        written: u32;
        if W.WriteFile(fd, (cast(*u8) data) + total, request_size(count-total), *written, null) == .FALSE return false;
        if !written {
            ERROR_WRITE_FAULT :: 29;
            W.SetLastError(ERROR_WRITE_FAULT);
            return false;
        }
        total += cast(s64) written;
    }
    return true;
}

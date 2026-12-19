// Windows file streams and path operations. The handle owns the cursor;
// there is no second buffered view or CRT descriptor to synchronize.
#scope_file
#import "Basic";
W :: #import "Windows";
Utf :: #import "Windows_Utf8";
kernel32 :: #system_library "kernel32";
MoveFileExW :: (source: *u16, destination: *u16, flags: u32) -> W.BOOL #foreign kernel32;

#scope_export

File :: struct {
    handle: W.HANDLE;
}

// Opens for reading or for update at offset zero. Update creates the file
// if missing and truncates it unless keep_existing_content is set. Other
// opens may read, write, rename or delete while this handle is live.
file_open :: (name: string, for_writing := false, keep_existing_content := false, log_errors := true) -> (file: File, success: bool) {
    access: u32 = W.GENERIC_READ;
    disposition: u32 = W.OPEN_EXISTING;
    if for_writing {
        access |= W.GENERIC_WRITE;
        disposition = ifx keep_existing_content then W.OPEN_ALWAYS else W.CREATE_ALWAYS;
    }
    fd := open_file_descriptor(name, access, disposition, log_errors = log_errors);
    return .{handle = fd}, fd != null;
}

file_close :: (file: *File) {
    if file.handle == null return;
    W.CloseHandle(file.handle);
    file.handle = null;
}

file_length :: (file: File) -> s64, bool {
    size: W.LARGE_INTEGER;
    if W.GetFileSizeEx(file.handle, *size) == .FALSE return 0, false;
    return size.QuadPart, true;
}

file_set_position :: (file: File, position: s64) -> bool {
    if position < 0 {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return false;
    }
    distance: W.LARGE_INTEGER;
    distance.QuadPart = position;
    return W.SetFilePointerEx(file.handle, distance, null, W.FILE_BEGIN) != .FALSE;
}

file_current_position :: (file: File) -> s64, bool {
    distance, position: W.LARGE_INTEGER;
    distance.QuadPart = 0;
    if W.SetFilePointerEx(file.handle, distance, *position, W.FILE_CURRENT) == .FALSE return 0, false;
    return position.QuadPart, true;
}

file_write :: (file: *File, data: *void, length: s64) -> bool {
    if file.handle == null {
        W.SetLastError(W.ERROR_INVALID_HANDLE);
        return false;
    }
    return write_all_to_descriptor(file.handle, data, length);
}

// EOF (including no remaining bytes) is success; errors retain the count
// from all preceding successful reads.
file_read :: (file: File, buffer: *void, byte_count: s64) -> success: bool, bytes_read: s64 {
    if file.handle == null {
        W.SetLastError(W.ERROR_INVALID_HANDLE);
        return false, 0;
    }
    if byte_count < 0 || (byte_count > 0 && !buffer) {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return false, 0;
    }
    total: s64;
    while total < byte_count {
        got := read_from_descriptor(file.handle, (cast(*u8) buffer) + total, byte_count-total);
        if got < 0 return false, total;
        if got == 0 break;
        total += got;
    }
    return true, total;
}

// Resolve an existing file or directory through links. Keep the verbatim
// DOS/UNC prefix: stripping it can change which file the result names.
get_absolute_path :: (path: string, logger: Logger = context.logger, allocator := context.allocator) -> string, bool {
    fd := open_for_metadata(path);
    if fd == null return "", false;
    buffer: [512] u16 = ---;
    data := buffer.data;
    capacity := cast(u32) buffer.count;
    while true {
        count := W.GetFinalPathNameByHandleW(fd, data, capacity, 0);
        if !count break;
        if count < capacity {
            if !close_file_descriptor(fd, true) return "", false;
            return Utf.wide_to_utf8(data, cast(s32) count, allocator);
        }
        // Unlike the successful length, the required size includes the NUL.
        if count > 0x7fff_ffff {
            W.SetLastError(W.ERROR_ARITHMETIC_OVERFLOW);
            break;
        }
        capacity = count;
        data = cast(*u16) talloc(cast(s64) capacity * size_of(u16));
        if !data {
            descriptor_out_of_memory();
            break;
        }
    }
    close_file_descriptor(fd, false);
    return "", false;
}

file_delete :: (path: string) -> bool {
    name, ok := Utf.utf8_to_wide(path,, temp);
    return ok && W.DeleteFileW(name) != .FALSE;
}

delete_directory :: (path: string) -> bool {
    name, ok := Utf.utf8_to_wide(path,, temp);
    return ok && W.RemoveDirectoryW(name) != .FALSE;
}

// Rename within one volume; never emulate a rename with copy-and-delete.
file_move :: (source: string, destination: string) -> bool {
    MOVEFILE_REPLACE_EXISTING :: 1;
    src, converted := Utf.utf8_to_wide(source,, temp);
    if !converted return false;
    dst, ok := Utf.utf8_to_wide(destination,, temp);
    return ok && MoveFileExW(src, dst, MOVEFILE_REPLACE_EXISTING) != .FALSE;
}

#scope_file

separator :: (unit: u16) -> bool {
    return unit == #char "\\" || unit == #char "/";
}

// Avoid treating a dangling directory link as an existing directory.
existing_directory :: (name: *u16, attributes: u32) -> bool {
    if !(attributes & W.FILE_ATTRIBUTE_DIRECTORY) {
        W.SetLastError(W.ERROR_ALREADY_EXISTS);
        return false;
    }
    if !(attributes & W.FILE_ATTRIBUTE_REPARSE_POINT) return true;
    fd := open_wide_file_descriptor(name, 0, W.OPEN_EXISTING, W.FILE_FLAG_BACKUP_SEMANTICS);
    if fd == null return false;
    info: W.BY_HANDLE_FILE_INFORMATION;
    ok := W.GetFileInformationByHandle(fd, *info) != .FALSE;
    if !close_file_descriptor(fd, ok) return false;
    if info.dwFileAttributes & W.FILE_ATTRIBUTE_DIRECTORY return true;
    W.SetLastError(W.ERROR_ALREADY_EXISTS);
    return false;
}

ensure_directory :: (name: *u16) -> bool {
    attributes := W.GetFileAttributesW(name);
    if attributes != W.INVALID_FILE_ATTRIBUTES return existing_directory(name, attributes);
    error := W.GetLastError();
    if error != W.ERROR_FILE_NOT_FOUND && error != W.ERROR_PATH_NOT_FOUND return false;
    if W.CreateDirectoryW(name, null) != .FALSE return true;
    if W.GetLastError() != W.ERROR_ALREADY_EXISTS return false;
    // Another process may have created it meanwhile.
    attributes = W.GetFileAttributesW(name);
    if attributes == W.INVALID_FILE_ATTRIBUTES return false;
    return existing_directory(name, attributes);
}

#scope_export

// Work back only on missing-parent failures, then create the suffix in
// order. Reuse one private wide buffer, including on very deep paths.
make_directory_if_it_does_not_exist :: (path: string, recursive := false) -> bool {
    name, ok, count := Utf.utf8_to_wide(path,, temp);
    if !ok return false;
    if ensure_directory(name) return true;
    if !recursive || W.GetLastError() != W.ERROR_PATH_NOT_FOUND return false;
    // Forward slash is not a separator in the verbatim namespace. Never
    // create a parent based on a split Windows itself would not make.
    if count >= 4 && name[0] == #char "\\" && name[1] == #char "\\" && name[2] == #char "?" && name[3] == #char "\\" {
        for path if it == #char "/" return false;
    }
    end := count;
    while true {
        while end > 0 && separator(name[end-1]) end -= 1;
        while end > 0 && !separator(name[end-1]) end -= 1;
        while end > 0 && separator(name[end-1]) end -= 1;
        if !end || name[end-1] == #char ":" return false;
        saved := name[end];
        name[end] = 0;
        created := ensure_directory(name);
        name[end] = saved;
        if created break;
        if W.GetLastError() != W.ERROR_PATH_NOT_FOUND return false;
    }
    while end < count {
        while end < count && separator(name[end]) end += 1;
        if end == count break;
        while end < count && !separator(name[end]) end += 1;
        saved := name[end];
        name[end] = 0;
        created := ensure_directory(name);
        name[end] = saved;
        if !created return false;
    }
    return true;
}

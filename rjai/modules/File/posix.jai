// POSIX streams use stdio so callers may also borrow the FILE pointer.
#scope_file

#import "Basic";
#import "String";
#import "POSIX";

fdopen :: (fd: s32, mode: *u8) -> *FILE #foreign libc;
fflush :: (stream: *FILE) -> s32 #foreign libc;
feof :: (stream: *FILE) -> s32 #foreign libc;
ferror :: (stream: *FILE) -> s32 #foreign libc;
clearerr :: (stream: *FILE) #foreign libc;

#scope_export

// Copies share one stdio cursor. Close once through the owner; all borrowed
// copies expire at close. Use file_set_position when switching I/O direction.
File :: struct {
    handle: *FILE;
}

// Writing opens for update at offset zero, creating the file if needed.
// Unlike libc's default for a truncating open, both modes create with 0644
// subject to umask. On failure the returned handle is null.
file_open :: (name: string, for_writing := false, keep_existing_content := false, log_errors := true) -> (file: File, success: bool) {
    flags: s32 = O_RDONLY;
    mode: *u8 = "rb";
    if for_writing {
        flags = O_RDWR | O_CREAT;
        if !keep_existing_content flags |= O_TRUNC;
        mode = "rb+"; // open, not fdopen, already decided whether to truncate.
    }
    fd := open_file_descriptor(name, flags, log_errors);
    if fd < 0 return .{}, false;
    stream := fdopen(fd, mode);
    if stream return .{handle = stream}, true;
    // Ownership transfers only on success. Preserve the adoption error.
    error := errno();
    close(fd);
    if log_errors log_error("Could not open stream for \"%\": %", name, to_string(strerror(error)));
    __errno_location().* = error;
    return .{}, false;
}

// Consumes the stream even if a final flush fails. Use write_entire_file
// when success must include the result of closing the output.
file_close :: (file: *File) {
    if !file.handle return;
    fclose(file.handle);
    file.handle = null;
}

file_length :: (file: File) -> s64, bool {
    // Include pending output in the metadata without moving the logical cursor.
    if !file.handle || fflush(file.handle) != 0 return 0, false;
    info: stat_t;
    if fstat(fileno(file.handle), *info) != 0 return 0, false;
    return info.st_size, true;
}

file_set_position :: (file: File, position: s64) -> bool {
    if !file.handle || position < 0 return false;
    return fseeko(file.handle, position, SEEK_SET) == 0;
}

file_current_position :: (file: File) -> s64, bool {
    if !file.handle return 0, false;
    position := ftello(file.handle);
    return position, position >= 0;
}

file_write :: (file: *File, data: *void, length: s64) -> bool {
    if !file.handle || length < 0 return false;
    if !length return true;
    return data && fwrite(data, 1, xx length, file.handle) == cast(u64) length && ferror(file.handle) == 0;
}

// Reads up to byte_count bytes and returns the count actually read.
// A clean EOF is successful, including when no bytes remain. An I/O error
// returns false and the number of bytes read before the error.
file_read :: (file: File, buffer: *void, byte_count: s64) -> success: bool, bytes_read: s64 {
    if !file.handle || byte_count < 0 || (byte_count > 0 && !buffer) return false, 0;
    total: s64;
    while total < byte_count {
        __errno_location().* = 0; // Retry only an interruption of this read.
        got := fread(cast(*u8) buffer + total, 1, xx (byte_count - total), file.handle);
        total += cast(s64) got;
        if total == byte_count break;
        error := errno();
        if !ferror(file.handle) return feof(file.handle) != 0, total;
        if error != EINTR return false, total;
        clearerr(file.handle);
    }
    return true, total;
}

// The canonical absolute form of an existing path.
get_absolute_path :: (path: string, logger: Logger = context.logger, allocator := context.allocator) -> string, bool {
    buffer: [PATH_MAX] u8;
    name := c_path(path);
    if !name || !realpath(name, buffer.data) return "", false;
    result := copy_string(to_string(buffer.data), allocator);
    if result.data == null return "", false;
    return result, true;
}

// Recursive creates each missing parent first. A directory that already
// exists is success; anything else already at the path is failure.
make_directory_if_it_does_not_exist :: (path: string, recursive := false) -> bool {
    if !path return false;
    info: stat_t;
    if stat_path(path, *info) return S_ISDIR(info.st_mode);
    if recursive && errno() == ENOENT {
        // On POSIX only slash separates components. Backslash is part of the name.
        end := find_index_from_right(path, #char "/") + 1;
        parent := trim_right(slice(path, 0, end), "/");
        if parent && parent != path && !make_directory_if_it_does_not_exist(parent, recursive = true) return false;
    }
    c_path := c_path(path);
    if !c_path return false;
    if mkdir(c_path, 0o777) == 0 return true;
    // Another process may have created it meanwhile.
    return errno() == EEXIST && stat_path(path, *info) && S_ISDIR(info.st_mode);
}

// Removes an empty directory.
delete_directory :: (path: string) -> bool {
    name := c_path(path);
    return name && rmdir(name) == 0;
}

file_delete :: (path: string) -> bool {
    name := c_path(path);
    return name && unlink(name) == 0;
}

// Renames within one filesystem, replacing whatever the destination names.
file_move :: (source: string, destination: string) -> bool {
    src := c_path(source);
    if !src return false;
    dst := c_path(destination);
    return dst && rename(src, dst) == 0;
}

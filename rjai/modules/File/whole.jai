// Shared by the native File module and its private cross-compilation
// provider. No borrowed stream or platform error code escapes this scope.
#scope_file
#import "Basic";
#if DESCRIPTOR_OS == .WINDOWS {
    W :: #import "Windows";
} else #if DESCRIPTOR_OS == OS && DESCRIPTOR_CPU == CPU {
    #import "POSIX";
} else {
    #import "POSIX"(DESCRIPTOR_OS, DESCRIPTOR_CPU);
}

#load "builder_write.jai";

#scope_module
write_whole_file :: (path: string, data: *void, count: s64) -> bool {
    if count < 0 || (count > 0 && !data) {
        #if DESCRIPTOR_OS == .WINDOWS {
            W.SetLastError(W.ERROR_INVALID_PARAMETER);
        } else {
            restore_descriptor_error(EINVAL);
        }
        return false;
    }
    #if DESCRIPTOR_OS == .WINDOWS {
        fd := open_file_descriptor(path, W.GENERIC_WRITE, W.CREATE_ALWAYS, log_errors = false);
        if fd == null return false;
    } else {
        name := c_path(path);
        if !name return false;
        fd := open(name, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0o666);
        if fd < 0 return false;
    }
    written := write_all_to_descriptor(fd, data, count);
    return close_file_descriptor(fd, written);
}

write_whole_builder :: (path: string, builder: *String_Builder, do_reset: bool) -> bool {
    if !builder || builder.failed return false;
    #if DESCRIPTOR_OS == .WINDOWS {
        fd := open_file_descriptor(path, W.GENERIC_WRITE, W.CREATE_ALWAYS);
        if fd == null return false;
    } else {
        fd := open_file_descriptor(path, O_WRONLY | O_CREAT | O_TRUNC);
        if fd < 0 return false;
    }
    written: bool;
    if #compile_time {
        written = write_builder_compile_time(fd, builder);
    } else {
        written = write_builder_to_descriptor(fd, builder);
    }
    if !close_file_descriptor(fd, written) return false;
    if do_reset reset(builder);
    return true;
}

write_builder_compile_time :: (fd: File_Descriptor, builder: *String_Builder) -> bool {
    if !builder.initialized return true;
    block := get_base_buffer(builder);
    while block {
        if !write_builder_block_compile_time(fd, get_buffer_data(block), block.count, write_all_to_descriptor) return false;
        block = block.next;
    }
    return true;
}

read_whole_file :: (path: string, log_errors: bool, allocator: Allocator, zero_terminated: bool) -> string, bool {
    fd, opened := open_for_reading(path, log_errors);
    if !opened return "", false;
    result, ok := read_to_end(fd, allocator, zero_terminated);
    if !close_file_descriptor(fd, ok) {
        error := descriptor_error();
        if log_errors log_error("Could not finish reading file \"%\"", path);
        free(result.data, allocator);
        restore_descriptor_error(error);
        return "", false;
    }
    return result, true;
}

// On error return the partial allocation so the owner can release it
// without losing the read error. A rejected size hint is not a failure.
read_to_end :: (fd: File_Descriptor, allocator: Allocator, zero_terminated: bool) -> string, bool {
    result: string;
    capacity: s64;
    sentinel := cast(s64) zero_terminated;
    size := descriptor_size_hint(fd);
    if size > 0 && size <= S64_MAX - sentinel {
        hint := size + sentinel;
        result.data = cast(*u8) alloc(hint, allocator);
        if result.data capacity = hint;
    }
    chunk: [16384] u8 = ---;
    while true {
        spare := capacity - result.count - sentinel;
        if spare > 0 {
            got := read_from_descriptor(fd, result.data+result.count, spare);
            if got < 0 break;
            if got == 0 {
                if zero_terminated result.data[result.count] = 0;
                return result, true;
            }
            result.count += got;
            continue;
        }
        // At capacity, distinguish EOF from additional data before growing.
        got := read_from_descriptor(fd, chunk.data, chunk.count);
        if got < 0 break;
        if got > S64_MAX - result.count - sentinel {
            descriptor_out_of_memory();
            break;
        }
        needed := result.count + got + sentinel;
        if needed > capacity {
            next := needed;
            if capacity <= S64_MAX / 2 && capacity * 2 > next next = capacity * 2;
            buffer := realloc(result.data, next, capacity, allocator);
            if !buffer {
                descriptor_out_of_memory();
                break;
            }
            result.data = cast(*u8) buffer;
            capacity = next;
        }
        if got == 0 {
            if zero_terminated result.data[result.count] = 0;
            return result, true;
        }
        memcpy(result.data + result.count, chunk.data, got);
        result.count += got;
    }
    return result, false;
}

#if DESCRIPTOR_OS == .WINDOWS {
    open_for_metadata :: (path: string) -> W.HANDLE {
        return open_file_descriptor(path, 0, W.OPEN_EXISTING, W.FILE_FLAG_BACKUP_SEMANTICS, false);
    }

    path_exists :: (path: string) -> bool {
        fd := open_for_metadata(path);
        if fd == null return false;
        return close_file_descriptor(fd, true);
    }

    path_modtime_and_size :: (path: string) -> (modtime: Apollo_Time, size: s64, success: bool) {
        fd := open_for_metadata(path);
        if fd == null return .{}, 0, false;
        info: W.BY_HANDLE_FILE_INFORMATION;
        ok := W.GetFileInformationByHandle(fd, *info) != .FALSE;
        if !close_file_descriptor(fd, ok) return .{}, 0, false;
        if info.nFileSizeHigh > 0x7fff_ffff {
            W.SetLastError(W.ERROR_ARITHMETIC_OVERFLOW);
            return .{}, 0, false;
        }
        size := (cast(s64) info.nFileSizeHigh << 32) | cast(s64) info.nFileSizeLow;
        time := info.ftLastWriteTime;
        ticks := (cast(u64) time.dwHighDateTime << 32) | cast(u64) time.dwLowDateTime;
        return file_time_to_apollo(ticks), size, true;
    }

    File_Descriptor :: W.HANDLE;
    open_for_reading :: (path: string, log_errors: bool) -> W.HANDLE, bool {
        fd := open_file_descriptor(path, W.GENERIC_READ, W.OPEN_EXISTING, log_errors = log_errors);
        return fd, fd != null;
    }

    descriptor_size_hint :: (fd: W.HANDLE) -> s64 {
        size: W.LARGE_INTEGER;
        if W.GetFileSizeEx(fd, *size) == .FALSE return 0;
        return size.QuadPart;
    }

    descriptor_error :: () -> u32 { return W.GetLastError(); }
    restore_descriptor_error :: (error: u32) { W.SetLastError(error); }
    descriptor_out_of_memory :: () { W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY); }

    write_builder_to_descriptor :: (fd: W.HANDLE, builder: *String_Builder) -> bool {
        if !builder.initialized return true;
        block := get_base_buffer(builder);
        while block {
            if !write_all_to_descriptor(fd, get_buffer_data(block), block.count) return false;
            block = block.next;
        }
        return true;
    }
} else {
    stat_path :: (path: string, info: *stat_t) -> bool {
        if !path return false;
        c_path := c_path(path);
        if !c_path return false;
        return stat(c_path, info) == 0;
    }

    path_exists :: (path: string) -> bool {
        info: stat_t;
        return stat_path(path, *info);
    }

    path_modtime_and_size :: (path: string) -> (modtime: Apollo_Time, size: s64, success: bool) {
        info: stat_t;
        if !stat_path(path, *info) return .{}, 0, false;
        return file_time_to_apollo(info.st_mtim), info.st_size, true;
    }

    write_builder_to_descriptor :: (fd: s32, builder: *String_Builder) -> bool {
        if !builder.initialized return true;
        block := get_base_buffer(builder);
        // Bound both the vector count and the signed byte total accepted by writev.
        batch: [16] iovec = ---;
        while block {
            count, bytes: int;
            while block && count < batch.count {
                if block.count < 0 return false;
                if block.count > MAX_DESCRIPTOR_IO - bytes {
                    if count > 0 break;
                    if !write_all_to_descriptor(fd, get_buffer_data(block), block.count) return false;
                    block = block.next;
                    continue;
                }
                if block.count > 0 {
                    batch[count] = .{get_buffer_data(block), xx block.count};
                    count += 1;
                    bytes += block.count;
                }
                block = block.next;
            }
            if !write_vectors(fd, batch.data, count) return false;
        }
        return true;
    }

    // Consumes the scratch descriptors, not the builder. A short write may stop
    // anywhere, including in the middle of the first remaining vector.
    write_vectors :: (fd: s32, vectors: *iovec, count: int) -> bool {
        while count > 0 {
            written := writev(fd, vectors, xx count);
            if written < 0 && errno() == EINTR continue;
            if written <= 0 return false;
            remaining := cast(u64) written;
            while remaining >= vectors.iov_len {
                remaining -= vectors.iov_len;
                vectors += 1;
                count -= 1;
                if count == 0 return true;
            }
            vectors.iov_base = cast(*u8)vectors.iov_base + remaining;
            vectors.iov_len -= remaining;
        }
        return true;
    }

    File_Descriptor :: s32;
    open_for_reading :: (path: string, log_errors: bool) -> s32, bool {
        fd := open_file_descriptor(path, O_RDONLY, log_errors);
        return fd, fd >= 0;
    }

    descriptor_size_hint :: (fd: s32) -> s64 {
        info: stat_t;
        if fstat(fd, *info) == 0 && S_ISREG(info.st_mode) return info.st_size;
        return 0;
    }

    descriptor_error :: () -> s32 { return errno(); }
    restore_descriptor_error :: (error: s32) { __errno_location().* = error; }
    descriptor_out_of_memory :: () { restore_descriptor_error(ENOMEM); }
}

// Private descriptor operations for stream creation, whole-file I/O, copies
// and atomic output. Only the owner of the operation closes the descriptor.
#scope_file
#import "Basic";
#if DESCRIPTOR_OS == OS && DESCRIPTOR_CPU == CPU {
    #import "POSIX";
} else {
    #import "POSIX"(DESCRIPTOR_OS, DESCRIPTOR_CPU);
}

#scope_module
file_time_to_apollo :: (time: timespec) -> Apollo_Time {
    return seconds_to_apollo(time.tv_sec + APOLLO_EPOCH_UNIX_SECONDS) + nanoseconds_to_apollo(time.tv_nsec);
}

// A NUL byte would name a different path in libc. Reject it instead.
c_path :: (path: string) -> *u8 {
    for path if it == 0 {
        __errno_location().* = EINVAL;
        return null;
    }
    name := temp_c_string(path);
    if !name __errno_location().* = ENOMEM;
    return name;
}

open_file_descriptor :: (path: string, flags: s32, log_errors := true) -> s32 {
    name := c_path(path);
    fd: s32 = -1;
    if name fd = open(name, flags | O_CLOEXEC, 0o644);
    if fd < 0 && log_errors {
        error := errno();
        log_error("Could not open file \"%\": %", path, to_string(strerror(error)));
        __errno_location().* = error;
    }
    return fd;
}

// XNU rejects a read or write larger than INT_MAX even with 64-bit size_t.
#if DESCRIPTOR_OS == .MACOS {
    MAX_DESCRIPTOR_IO : s64 : 0x7fff_ffff;
} else {
    MAX_DESCRIPTOR_IO : s64 : S64_MAX;
}

// Success covers every byte. Failure can leave a prefix written; a zero
// write cannot progress. The caller retains the buffer and descriptor.
write_all_to_descriptor :: (fd: s32, data: *void, count: s64) -> bool {
    if count < 0 || (count > 0 && !data) return false;
    total: s64;
    while total < count {
        request := count-total;
        if request > MAX_DESCRIPTOR_IO request = MAX_DESCRIPTOR_IO;
        written := write(fd, (cast(*u8) data) + total, xx request);
        if written < 0 && errno() == EINTR continue;
        if written <= 0 return false;
        total += written;
    }
    return true;
}

read_from_descriptor :: (fd: s32, data: *u8, count: s64) -> s64 {
    if count > MAX_DESCRIPTOR_IO count = MAX_DESCRIPTOR_IO;
    while true {
        got := read(fd, data, xx count);
        if got >= 0 || errno() != EINTR return got;
    }
}

// Always consume fd. An earlier error takes precedence over a close error.
close_file_descriptor :: (fd: s32, success: bool) -> bool {
    if success return close(fd) == 0;
    error := errno();
    close(fd);
    __errno_location().* = error;
    return false;
}

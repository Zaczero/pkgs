// Native files, directories and file metadata. Copies of File share one
// cursor. Close once through the owner; borrowed copies expire at close.
// Use file_set_position when switching I/O direction or seeking to append.
#import "Basic";
#import "String";

#scope_file
Platform :: #import,file "../Platform/module.jai";

#if OS == .WINDOWS && (CPU == .X64 || CPU == .ARM64) {
    #load "descriptor.jai";
    #load "whole.jai";
    #load "windows.jai";
} else #if (OS == .LINUX || OS == .MACOS) && (CPU == .X64 || CPU == .ARM64) {
    #load "descriptor.jai";
    #load "whole.jai";
    #load "posix.jai";
} else {
    #load "../POSIX/requires_native.jai";
}

#scope_export

// Compare offsets with this sentinel. It does not replace
// the success flag or invalidate a successful nonnegative offset.
DUMB_LINUX_FAILURE_NUMBER : s64 : S64_MAX;

// Publish a staged file in one same-filesystem move. Never remove the
// destination first or fall back to copying across filesystems.
atomic_file_replace_or_just_rename_if_destination_file_does_not_exist :: (source: string, destination: string, log_errors := true) -> bool {
    if file_move(source, destination) return true;
    if log_errors log_error("Could not move file \"%\" to \"%\"", source, destination);
    return false;
}

// Success means the stream accepted the bytes, not that they reached disk.
file_write :: (file: *File, data: string) -> bool {
    return file_write(file, data.data, data.count);
}

file_write :: (file: *File, builder: *String_Builder, do_reset := true) -> bool {
    if !builder || builder.failed || file.handle == null return false;
    if builder.initialized {
        block := get_base_buffer(builder);
        while block {
            if #compile_time {
                if !write_builder_block_compile_time(file, get_buffer_data(block), block.count, file_write) return false;
            } else {
                if !file_write(file, get_buffer_data(block), block.count) return false;
            }
            block = block.next;
        }
    }
    if do_reset reset(builder);
    return true;
}

write_entire_file :: (path: string, contents: string) -> bool {
    return write_entire_file(path, contents.data, contents.count);
}

write_entire_file :: (path: string, data: *void, count: s64) -> bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.write_bytes(path, data, count);
        } else {
            return write_whole_file(path, data, count);
        }
    } else {
        return write_whole_file(path, data, count);
    }
}

write_entire_file :: (path: string, builder: *String_Builder, do_reset := true) -> bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.write_builder(path, builder, do_reset);
        } else {
            return write_whole_builder(path, builder, do_reset);
        }
    } else {
        return write_whole_builder(path, builder, do_reset);
    }
}

// Read to EOF; stat size is not a content boundary (notably for procfs).
// When requested the owned buffer includes a NUL outside its counted view.
read_entire_file :: (path: string, log_errors := true, allocator := context.allocator, zero_terminated := false) -> string, bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.read_file(path, log_errors, allocator, zero_terminated);
        } else {
            return read_whole_file(path, log_errors, allocator, zero_terminated);
        }
    } else {
        return read_whole_file(path, log_errors, allocator, zero_terminated);
    }
}

// Follow links, including links to directories. Like whole-file I/O,
// these queries inspect the compiler host during #run.
file_exists :: (path: string) -> bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.file_exists(path);
        } else {
            return path_exists(path);
        }
    } else {
        return path_exists(path);
    }
}

file_modtime_and_size :: (path: string) -> (modtime: Apollo_Time, size: s64, success: bool) {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.file_modtime_and_size(path);
        } else {
            return path_modtime_and_size(path);
        }
    } else {
        return path_modtime_and_size(path);
    }
}

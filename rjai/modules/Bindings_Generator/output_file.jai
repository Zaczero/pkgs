#scope_module;

#import "Basic";
#if OS != .WINDOWS { #import "POSIX"; }
#load "../File/descriptor.jai";
#load "../File/builder_write.jai";

Output_Publication_Result :: enum u8 {
    PUBLISHED;
    NOT_PUBLISHED;
    OUTCOME_UNCERTAIN;
}

// Only borrow builder buffers, including during newline normalization.
write_generated_bytes :: (temporary_fd: $Descriptor, builder: *String_Builder, normalize_final_newline: bool) -> bool {
    if builder.initialized {
        // Buffers link forward only. Locate the final content byte first so
        // earlier line endings, including whole buffers of them, stay intact.
        last: *String_Builder.Buffer;
        last_count: s64;
        if normalize_final_newline {
            scan := get_base_buffer(builder);
            while scan {
                count := scan.count;
                data := get_buffer_data(scan);
                while count && (data[count - 1] == #char "\r" || data[count - 1] == #char "\n") count -= 1;
                if count {
                    last = scan;
                    last_count = count;
                }
                scan = scan.next;
            }
        }

        buffer := get_base_buffer(builder);
        while buffer && (!normalize_final_newline || last) {
            count := ifx buffer == last then last_count else buffer.count;
            if count {
                data := get_buffer_data(buffer);
                if #compile_time {
                    if !write_builder_block_compile_time(temporary_fd, data, count, write_all_to_descriptor) return false;
                } else {
                    if !write_all_to_descriptor(temporary_fd, data, count) return false;
                }
            }
            if buffer == last break;
            buffer = buffer.next;
        }
    }
    if normalize_final_newline {
        newline := "\n";
        if !write_all_to_descriptor(temporary_fd, newline.data, newline.count) return false;
    }

    return true;
}

#if OS == .WINDOWS {
    #load "windows_output.jai";
} else {
// This is atomic replacement of the resolved regular-file pathname. The
// destination inode is replaced, so hard links and open descriptors continue
// to name the old file. Existing destinations contribute only their ordinary
// 0777 permission bits; the replacement's owner, group, default ACL and other
// creation metadata come from the creating process and directory. Special
// mode bits are deliberately not copied.
//
// A stable directory namespace and stable final-symlink target are required
// from resolution through rename. A stable final symlink is followed and its
// target pathname is replaced, leaving the link itself intact. This operation
// does not provide power-loss durability. Linux can release a descriptor even
// when close reports EINTR, so every descriptor below is consumed exactly once.
// Borrow the builder unchanged. By default publish its exact bytes; normalization
// replaces the entire trailing CR/LF run (even an empty one) with one LF.
write_generated_output :: (
    output_filename: string,
    builder: *String_Builder,
    normalize_final_newline := false,
) -> Output_Publication_Result {
    allocator := context.allocator;
    if !builder || builder.failed return .NOT_PUBLISHED;

    destination, resolved := resolve_generated_output_path(output_filename);
    if !resolved return .NOT_PUBLISHED;
    defer free(destination.data, allocator);

    destination_c := generated_output_c_string(destination, allocator);
    if !destination_c return .NOT_PUBLISHED;
    defer free(destination_c, allocator);

    destination_info: stat_t;
    preserve_mode := false;
    destination_mode: mode_t;
    if lstat(destination_c, *destination_info) == 0 {
        if !S_ISREG(destination_info.st_mode) return .NOT_PUBLISHED;

        admission_fd := open(destination_c, O_WRONLY | O_CLOEXEC | O_NONBLOCK);
        if admission_fd < 0 return .NOT_PUBLISHED;
        opened_info: stat_t;
        admitted := fstat(admission_fd, *opened_info) == 0 && S_ISREG(opened_info.st_mode);
        if admitted destination_mode = opened_info.st_mode & 0o777;
        admission_closed := close(admission_fd) == 0;
        if !admitted || !admission_closed return .NOT_PUBLISHED;
        preserve_mode = true;
    } else if errno() != ENOENT {
        return .NOT_PUBLISHED;
    }

    directory, _, split := generated_output_split_path(destination);
    if !split return .NOT_PUBLISHED;

    creation_mode: mode_t = 0o666;
    if preserve_mode creation_mode = 0o600;

    attempt: u64;
    temporary_c: *u8;
    temporary_fd: s32 = -1;
    descriptor_open := false;
    temporary_owned := false;
    defer if temporary_c free(temporary_c, allocator);
    defer {
        if descriptor_open {
            close(temporary_fd);
            descriptor_open = false;
        }
        if temporary_c && temporary_owned {
            while unlink(temporary_c) != 0 {
                if errno() != EINTR break;
            }
        }
    }

    while true {
        // Explicit FormatInt values keep ambient grouping out of the path.
        name_builder: String_Builder;
        name_builder.allocator = allocator;
        printed := print_to_builder(
            *name_builder,
            ".jai-bindings-%-%.tmp",
            formatInt(getpid(), base = 10, minimum_digits = 1, digits_per_comma = 0, comma_string = "", padding = #char "0"),
            formatInt(attempt, base = 10, minimum_digits = 1, digits_per_comma = 0, comma_string = "", padding = #char "0"),
        );
        if !printed || name_builder.failed {
            free_buffers(*name_builder);
            return .NOT_PUBLISHED;
        }
        name_length := builder_string_length(*name_builder);
        temporary_name: string;
        {
            push_allocator(allocator);
            temporary_name = builder_to_string(*name_builder, do_reset = false);
        }
        free_buffers(*name_builder);
        if !name_length || !temporary_name.data || temporary_name.count != name_length {
            free(temporary_name.data, allocator);
            return .NOT_PUBLISHED;
        }

        candidate, candidate_joined := generated_output_join(directory, temporary_name, allocator);
        free(temporary_name.data, allocator);
        if !candidate_joined {
            return .NOT_PUBLISHED;
        }
        if candidate == destination {
            free(candidate.data, allocator);
            if attempt == U64_MAX return .NOT_PUBLISHED;
            attempt += 1;
            continue;
        }
        candidate_c := generated_output_c_string(candidate, allocator);
        if !candidate_c {
            free(candidate.data, allocator);
            return .NOT_PUBLISHED;
        }

        candidate_fd := open(candidate_c, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, creation_mode);
        if candidate_fd >= 0 {
            // Arm custody before freeing candidate storage through its allocator.
            temporary_c = candidate_c;
            temporary_fd = candidate_fd;
            descriptor_open = true;
            temporary_owned = true;
            free(candidate.data, allocator);
            break;
        }

        open_error := errno();
        free(candidate_c, allocator);
        free(candidate.data, allocator);
        if open_error != EEXIST || attempt == U64_MAX return .NOT_PUBLISHED;
        attempt += 1;
    }

    if !write_generated_bytes(temporary_fd, builder, normalize_final_newline) return .NOT_PUBLISHED;

    if preserve_mode && fchmod(temporary_fd, destination_mode) != 0 return .NOT_PUBLISHED;

    closed := close(temporary_fd) == 0;
    descriptor_open = false;
    if !closed return .NOT_PUBLISHED;
    if rename(temporary_c, destination_c) != 0 {
        // POSIX/Linux filesystems can report EIO after committing the rename.
        // The temporary name may already be free, so relinquish it rather
        // than unlinking a replacement created by another process.
        if errno() == EIO {
            temporary_owned = false;
            return .OUTCOME_UNCERTAIN;
        }
        return .NOT_PUBLISHED;
    }

    temporary_owned = false;
    return .PUBLISHED;
}

resolve_generated_output_path :: (output_filename: string) -> path: string, success: bool {
    allocator := context.allocator;
    if output_filename.count <= 0 || output_filename.count >= PATH_MAX return "", false;
    for output_filename if it == 0 return "", false;

    current: string;
    current.data = cast(*u8) alloc(output_filename.count, allocator);
    if !current.data return "", false;
    current.count = output_filename.count;
    memcpy(current.data, output_filename.data, output_filename.count);

    followed_links: u32;
    while true {
        current_c := generated_output_c_string(current, allocator);
        if !current_c {
            free(current.data, allocator);
            return "", false;
        }

        resolved_buffer: [PATH_MAX] u8;
        // Resolve existing paths and complete symlink chains without libc-owned
        // result storage.
        resolved_c := realpath(current_c, resolved_buffer.data);
        resolution_error: s32;
        if !resolved_c resolution_error = errno();
        free(current_c, allocator);

        if resolved_c {
            result, copied := generated_output_copy_c_path(resolved_buffer.data, PATH_MAX, allocator);
            free(current.data, allocator);
            return result, copied;
        }
        if resolution_error != ENOENT {
            free(current.data, allocator);
            return "", false;
        }

        // Resolve only the parent. Keeping the last component unchanged lets
        // the kernel interpret its `..` and symlink components normally.
        parent, basename, split := generated_output_split_path(current);
        if !split {
            free(current.data, allocator);
            return "", false;
        }
        if !parent.count parent = ".";

        parent_c := generated_output_c_string(parent, allocator);
        if !parent_c {
            free(current.data, allocator);
            return "", false;
        }
        parent_buffer: [PATH_MAX] u8;
        parent_resolved := realpath(parent_c, parent_buffer.data);
        free(parent_c, allocator);
        if !parent_resolved {
            free(current.data, allocator);
            return "", false;
        }

        canonical_parent, parent_copied := generated_output_copy_c_path(parent_buffer.data, PATH_MAX, allocator);
        if !parent_copied {
            free(current.data, allocator);
            return "", false;
        }
        joined, joined_ok := generated_output_join(canonical_parent, basename, allocator);
        if !joined_ok {
            free(canonical_parent.data, allocator);
            free(current.data, allocator);
            return "", false;
        }
        free(canonical_parent.data, allocator);

        joined_c := generated_output_c_string(joined, allocator);
        if !joined_c {
            free(joined.data, allocator);
            free(current.data, allocator);
            return "", false;
        }
        entry_info: stat_t;
        entry_status := lstat(joined_c, *entry_info);
        entry_error: s32;
        if entry_status != 0 entry_error = errno();
        if entry_status != 0 && entry_error != ENOENT {
            free(joined_c, allocator);
            free(joined.data, allocator);
            free(current.data, allocator);
            return "", false;
        }

        if entry_status == 0 && S_ISLNK(entry_info.st_mode) {
            // This fallback follows dangling final links that realpath cannot
            // finish resolving; stop at Linux's 40-link limit.
            if followed_links >= 40 {
                free(joined_c, allocator);
                free(joined.data, allocator);
                free(current.data, allocator);
                return "", false;
            }

            link_buffer: [PATH_MAX + 1] u8;
            link_count := readlink(joined_c, link_buffer.data, PATH_MAX);
            free(joined_c, allocator);
            // A full buffer may be a truncated target, so never follow it.
            if link_count < 0 || link_count == PATH_MAX {
                free(joined.data, allocator);
                free(current.data, allocator);
                return "", false;
            }
            link_buffer[link_count] = 0;
            link_text: string;
            link_text.data = link_buffer.data;
            link_text.count = link_count;
            if !link_text.count {
                free(joined.data, allocator);
                free(current.data, allocator);
                return "", false;
            }

            next: string;
            if link_text[0] == #char "/" {
                next.data = cast(*u8) alloc(link_text.count, allocator);
                if next.data {
                    next.count = link_text.count;
                    memcpy(next.data, link_text.data, link_text.count);
                }
            } else {
                link_parent, _, link_split := generated_output_split_path(joined);
                if link_split {
                    joined_target, target_ok := generated_output_join(link_parent, link_text, allocator);
                    if target_ok next = joined_target;
                }
            }
            free(joined.data, allocator);
            free(current.data, allocator);
            if !next.data return "", false;
            current = next;
            followed_links += 1;
            continue;
        }

        free(joined_c, allocator);
        free(current.data, allocator);
        return joined, true;
    }
}

generated_output_split_path :: (path: string) -> directory: string, basename: string, success: bool {
    if path.count <= 0 return "", "", false;

    directory: string;
    basename: string;
    slash: s64 = -1;
    for i: 0..path.count-1 if path[i] == #char "/" slash = i;
    if slash < 0 {
        directory = ".";
        basename.data = path.data;
        basename.count = path.count;
    } else {
        if slash == 0 {
            directory = "/";
        } else {
            directory.data = path.data;
            directory.count = slash;
        }
        basename.data = path.data + slash + 1;
        basename.count = path.count - slash - 1;
    }
    if !basename.count return "", "", false;
    return directory, basename, true;
}

generated_output_join :: (directory: string, name: string, allocator: Allocator) -> result: string, success: bool {
    if !directory.count || !name.count || directory.count < 0 || name.count < 0 return "", false;
    result: string;
    slash_count := ifx directory[directory.count - 1] == #char "/" then 0 else 1;
    if name.count > S64_MAX - directory.count - slash_count return "", false;
    count := directory.count + name.count + slash_count;
    if count >= PATH_MAX return "", false;

    result.data = cast(*u8) alloc(count, allocator);
    if !result.data return "", false;
    result.count = count;
    memcpy(result.data, directory.data, directory.count);
    offset := directory.count;
    if slash_count {
        result.data[offset] = #char "/";
        offset += 1;
    }
    memcpy(result.data + offset, name.data, name.count);
    return result, true;
}

generated_output_c_string :: (path: string, allocator: Allocator) -> *u8 {
    if path.count <= 0 || path.count == S64_MAX return null;
    for path if it == 0 return null;

    result := cast(*u8) alloc(path.count + 1, allocator);
    if !result return null;
    memcpy(result, path.data, path.count);
    result[path.count] = 0;
    return result;
}

generated_output_copy_c_path :: (path: *u8, capacity: s64, allocator: Allocator) -> result: string, success: bool {
    count: s64;
    while count < capacity && path[count] != 0 count += 1;
    if count == 0 || count == capacity return "", false;

    result: string;
    result.data = cast(*u8) alloc(count, allocator);
    if !result.data return "", false;
    result.count = count;
    memcpy(result.data, path, count);
    return result, true;
}
}

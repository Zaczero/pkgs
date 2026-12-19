// Unix directory and copy operations.
#scope_file
#import "Basic";
#import "File";
#if DESCRIPTOR_OS == OS && DESCRIPTOR_CPU == CPU {
    #import "POSIX";
} else {
    #import "POSIX"(DESCRIPTOR_OS, DESCRIPTOR_CPU);
}
#import "String";
Tables :: #import "Hash_Table";

#scope_export

// Follow links, but only copy between distinct regular files. Nonblocking
// opens let us reject FIFOs even when the other end is closed. A failure
// writing the destination can leave it partial.
copy_file :: (source: string, destination: string, allocator := context.allocator) -> bool {
    input := open_file_descriptor(source, O_RDONLY | O_NONBLOCK);
    if input < 0 return false;
    defer close(input);
    src: stat_t;
    if fstat(input, *src) != 0 || !S_ISREG(src.st_mode) return false;
    output := open_file_descriptor(destination, O_WRONLY | O_CREAT | O_NONBLOCK);
    if output < 0 return false;
    return copy_and_close_output(*src, input, output, recursive = false);
}

#scope_file
copy_and_close_output :: (src: *stat_t, input: s32, output: s32, recursive: bool) -> bool {
    complete := copy_contents(src, input, output, recursive);
    return close_file_descriptor(output, complete);
}

copy_contents :: (src: *stat_t, input: s32, output: s32, recursive: bool) -> bool {
    dst: stat_t;
    if fstat(output, *dst) != 0 || !S_ISREG(dst.st_mode) return false;
    // Another name may be a different source entry, even one not yet visited.
    if recursive && dst.st_nlink > 1 return false;
    if src.st_dev == dst.st_dev && src.st_ino == dst.st_ino return false;
    if ftruncate(output, 0) != 0 return false;
    block: [32768] u8 = ---;
    while true {
        got := read(input, block.data, xx block.count);
        if got < 0 && errno() == EINTR continue;
        if got <= 0 return got == 0;
        if !write_all_to_descriptor(output, block.data, got) return false;
    }
}
#scope_export

// Merge regular files and directories into a separate tree. Skip source
// symlinks and special files; refuse symlink roots (including with a trailing
// slash or dot), destination symlinks and multiply linked output files.
// Destination directories need not be readable. Reject equal or nested roots
// before copying files; mkdir may already have created parents. Assume stable
// trees without bind-mount aliases. Other failures may leave partial output.
copy_directory :: (source: string, destination: string, allocator := context.allocator) -> bool {
    root := open_copy_root(source);
    if root < 0 return false;
    defer close(root);
    if !make_directory_if_it_does_not_exist(destination, recursive = true) return false;
    target := open_copy_root(destination, DIRECTORY_LOOKUP);
    if target < 0 return false;
    defer close(target);
    src, info: stat_t;
    if fstat(root, *src) != 0 || fstat(target, *info) != 0 return false;
    top, ok := copy_ancestry(target, destination, info, *src);
    if !ok return false;
    other, separate := copy_ancestry(root, source, src, *info);
    if !separate return false;
    if !same_directory(top, other) && !separate_copy_paths(root, target) return false;
    visited: Directory_Set;
    visited.allocator = allocator;
    defer Tables.deinit(*visited);
    return copy_children(root, target, .{device_key(info.st_dev), info.st_ino}, *visited);
}

is_directory :: (path: string) -> bool {
    info: stat_t;
    name := c_path(path);
    return name && stat(name, *info) == 0 && S_ISDIR(info.st_mode);
}

#scope_file

dirfd :: (directory: *DIR) -> s32 #foreign libc;

openat :: (directory: s32, name: *u8, flags: s32, args: ..Any) -> s32 #foreign libc;
mkdirat :: (directory: s32, name: *u8, mode: mode_t) -> s32 #foreign libc;
#if DESCRIPTOR_OS == .MACOS && DESCRIPTOR_CPU == .X64 {
    fdopendir :: (fd: s32) -> *DIR #foreign libc "fdopendir$INODE64";
    fstatat :: (directory: s32, name: *u8, info: *stat_t, flags: s32) -> s32 #foreign libc "fstatat$INODE64";
} else {
    fdopendir :: (fd: s32) -> *DIR #foreign libc;
    fstatat :: (directory: s32, name: *u8, info: *stat_t, flags: s32) -> s32 #foreign libc;
}

// Only source enumeration needs read permission. Destination and ancestor
// descriptors are used for metadata and lookup relative to the directory.
#if DESCRIPTOR_OS == .MACOS {
    O_SEARCH :: 0x40000000 | O_DIRECTORY;
    DIRECTORY_LOOKUP :: O_SEARCH;
} else {
    DIRECTORY_LOOKUP :: O_PATH;
}

// Darwin dev_t is signed. Keep every bit even for negative device IDs.
device_key :: (device: dev_t) -> u64 #no_context {
    #if DESCRIPTOR_OS == .MACOS return cast,no_check(u32) device;
    else return device;
}

DIRECTORY_FLAGS :: O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW;

// A trailing slash or dot would make a root symlink an intermediate
// component and bypass O_NOFOLLOW. Guard the root itself; if the caller
// supplied dots, still require search permission to resolve them.
open_copy_root :: (path: string, access: s32 = O_RDONLY) -> s32 {
    root := trim_right(path, "/");
    has_dot_suffix := false;
    while root.count >= 2 && root[root.count - 2] == #char "/" && root[root.count - 1] == #char "." {
        has_dot_suffix = true;
        root = trim_right(slice(root, 0, root.count - 1), "/");
    }
    if !root root = ifx has_dot_suffix then "/" else path;
    name := c_path(root);
    if !name return -1;
    if !has_dot_suffix return open(name, access | DIRECTORY_FLAGS);
    fd := open(name, DIRECTORY_LOOKUP | DIRECTORY_FLAGS);
    if fd < 0 return -1;
    defer close(fd);
    return openat(fd, ".", access | DIRECTORY_FLAGS);
}

// Walk both chains until the filesystem root or a non-searchable ancestor.
// A shared endpoint proves separation if neither chain crossed the other
// copy root. Do not assume a permission error alone proves separation.
copy_ancestry :: (directory: s32, path: string, info: stat_t, root: *stat_t) -> Directory_Identity, bool {
    current := directory;
    defer if current != directory close(current);
    while true {
        id := Directory_Identity.{device_key(info.st_dev), info.st_ino};
        if id.device == device_key(root.st_dev) && id.inode == root.st_ino return .{}, false;
        flags :: DIRECTORY_LOOKUP | O_DIRECTORY | O_CLOEXEC;
        parent := openat(current, "..", flags);
        if parent < 0 && errno() == EACCES {
            // Reading an empty directory need not grant search permission.
            // Its final component was opened without following symlinks.
            if current != directory return id, true;
            trimmed := trim_right(path, "/");
            end := find_index_from_right(trimmed, #char "/") + 1;
            name := slice(trimmed, end, trimmed.count - end);
            if !name || name == "." || name == ".." return id, true;
            prefix := slice(trimmed, 0, end);
            ancestor := c_path(ifx prefix then prefix else ".");
            if !ancestor return .{}, false;
            parent = open(ancestor, flags);
        }
        if parent < 0 return .{}, false;
        if current != directory close(current);
        current = parent;
        if fstat(current, *info) != 0 return .{}, false;
        if device_key(info.st_dev) == id.device && info.st_ino == id.inode return id, true;
    }
}

// Only needed if ancestry walks stop at different permission boundaries,
// e.g. a retained cwd below a locked parent and an absolute output path.
// Compare the opened directories' kernel paths, never the input spellings.
descriptor_path_length :: (fd: s32, buffer: *u8) -> s64 {
    #if DESCRIPTOR_OS == .MACOS {
        if fcntl(fd, F_GETPATH, buffer) < 0 return -1;
        return to_string(buffer).count;
    } else {
        link_name := c_path(tprint("/proc/self/fd/%", fd));
        if !link_name return -1;
        return readlink(link_name, buffer, PATH_MAX);
    }
}

separate_copy_paths :: (a: s32, b: s32) -> bool {
    left, right: [PATH_MAX] u8 = ---;
    x := descriptor_path_length(a, left.data);
    if x < 0 return false;
    y := descriptor_path_length(b, right.data);
    if x <= 1 || y <= 1 || x >= PATH_MAX || y >= PATH_MAX return false;
    if left[0] != #char "/" || right[0] != #char "/" return false;
    for 0..min(x, y)-1 if left[it] != right[it] return true;
    if x == y return false;
    if x < y return right[x] != #char "/";
    return left[y] != #char "/";
}

// A null entry is EOF only with errno clear. Skip dot entries centrally.
next_entry :: (dir: *DIR) -> *dirent, bool {
    while true {
        __errno_location().* = 0;
        entry := readdir(dir);
        if !entry return null, errno() == 0;
        name := to_string(entry.d_name.data);
        if name != "." && name != ".." return entry, true;
    }
}

copy_children :: (src: s32, dst: s32, destination_root: Directory_Identity, visited: *Directory_Set) -> bool {
    info: stat_t;
    if fstat(src, *info) != 0 return false;
    if device_key(info.st_dev) == destination_root.device && info.st_ino == destination_root.inode return false;
    if !first_visit(visited, device_key(info.st_dev), info.st_ino) return true;
    // fdopendir takes ownership; keep the directory fd borrowed from the caller.
    scan := fcntl(src, F_DUPFD_CLOEXEC, 0);
    if scan < 0 return false;
    dir := fdopendir(scan);
    if !dir return close_file_descriptor(scan, false);
    defer closedir(dir);
    while true {
        entry, ok := next_entry(dir);
        if !entry return ok;
        name := entry.d_name.data;
        kind := entry.d_type;
        if kind == DT_UNKNOWN {
            if fstatat(src, name, *info, AT_SYMLINK_NOFOLLOW) != 0 return false;
            if S_ISDIR(info.st_mode) kind = DT_DIR;
            else if S_ISREG(info.st_mode) kind = DT_REG;
        }
        if kind == DT_DIR {
            child := openat(src, name, DIRECTORY_FLAGS);
            if child < 0 return false;
            defer close(child);
            if mkdirat(dst, name, 0o777) != 0 && errno() != EEXIST return false;
            target := openat(dst, name, DIRECTORY_LOOKUP | DIRECTORY_FLAGS);
            if target < 0 return false;
            defer close(target);
            if !copy_children(child, target, destination_root, visited) return false;
        } else if kind == DT_REG {
            input := openat(src, name, O_RDONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW);
            if input < 0 return false;
            defer close(input);
            if fstat(input, *info) != 0 || !S_ISREG(info.st_mode) return false;
            output := openat(dst, name, O_WRONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW | O_CREAT, 0o666);
            if output < 0 return false;
            if !copy_and_close_output(*info, input, output, recursive = true) return false;
        }
    }
}

#scope_module
release_directory_set :: (visited: *Directory_Set) {
    error := errno();
    Tables.deinit(visited);
    __errno_location().* = error;
}

walk_directory :: (path: string, recursive: bool, selection: Selection, proc: $Visitor, data: $Data, visited: *Directory_Set, allocation_failed: *bool) -> bool {
    info: stat_t;
    directory_path := c_path(path);
    if !directory_path return false;
    directory := opendir(directory_path);
    if !directory return false;
    errno_slot := __errno_location();
    defer {
        error := errno_slot.*;
        closedir(directory);
        errno_slot.* = error;
    }
    fd := dirfd(directory);
    if fstat(fd, *info) != 0 return false;
    if !first_visit(visited, device_key(info.st_dev), info.st_ino) return true;

    separator := ifx path.count && path[path.count - 1] == #char "/" then "" else "/";
    while true {
        entry, ok := next_entry(directory);
        if !entry return ok;
        name := to_string(entry.d_name.data);

        full_name, joined := join(path, separator, name);
        if !joined return false;
        defer {
            error := errno_slot.*;
            free(full_name);
            errno_slot.* = error;
        }
        visit: File_Visit_Info;
        visit.short_name = name;
        visit.full_name = full_name;
        if !entry_metadata(*visit, fd, entry, selection) {
            error := errno_slot.*;
            visit.had_error = true;
            proc(*visit, data);
            errno_slot.* = error;
            return false;
        }
        visit.descend_into_directory = recursive && visit.is_directory && (!visit.is_symlink || selection.follow_directory_symlinks);
        wanted := (visit.is_symlink && selection.symlinks)
            || (!visit.is_symlink && ((visit.is_directory && selection.directories) || (visit.is_regular && selection.files)));
        if wanted {
            proc(*visit, data);
            if allocation_failed.* || visit.had_error return false;
        }
        if visit.descend_into_directory {
            nested_success: bool = walk_directory(full_name, recursive, selection, proc, data, visited, allocation_failed);
            if !nested_success return false;
        }
    }
    return true;
}

#scope_file
// Keep the d_type fast path for names and unselected entries. Otherwise
// use one no-follow lookup for both type and time in the open directory.
entry_metadata :: (visit: *File_Visit_Info, fd: s32, entry: *dirent, selection: Selection) -> bool {
    if entry.d_type == DT_DIR {
        if selection.names_only || !selection.directories { visit.is_directory = true; return true; }
    } else if entry.d_type == DT_REG {
        if selection.names_only || !selection.files { visit.is_regular = true; return true; }
    } else if entry.d_type != DT_UNKNOWN && entry.d_type != DT_LNK return true;

    info: stat_t;
    if fstatat(fd, entry.d_name.data, *info, AT_SYMLINK_NOFOLLOW) != 0 return false;
    visit.is_symlink = S_ISLNK(info.st_mode);
    if !selection.names_only {
        visit.modification_time = file_time_to_apollo(info.st_mtim);
    }
    if visit.is_symlink {
        if !selection.follow_directory_symlinks return true;
        if fstatat(fd, entry.d_name.data, *info, 0) != 0 return false;
    } else visit.is_regular = S_ISREG(info.st_mode);
    visit.is_directory = S_ISDIR(info.st_mode);
    return true;
}

// Own descriptors, identity tables and cleanup within one executing ABI.
#module_parameters(DESCRIPTOR_OS := OS, DESCRIPTOR_CPU := CPU);
#import "Basic";

#scope_file
Tables :: #import "Hash_Table";
Hash :: #import "Hash";
Entry :: #import,file "entry.jai";
#if DESCRIPTOR_OS == .WINDOWS {
    Win :: #import "Windows";
    #load "../File/windows_descriptor.jai";
    #load "windows.jai";
} else {
    #load "../File/posix_descriptor.jai";
    #load "posix.jai";
}

#scope_module
File_Visit_Info :: Entry.File_Visit_Info;

#scope_export
visit_files :: (start_path: string, recursive: bool, user_data: $Data, proc: $Visitor, visit_files := true, visit_directories := false, visit_symlinks := false, follow_directory_symlinks := false) -> bool {
    selection := Selection.{
        files = visit_files,
        directories = visit_directories,
        symlinks = visit_symlinks,
        follow_directory_symlinks = follow_directory_symlinks,
    };
    visited: Directory_Set;
    allocation_failed: bool;
    defer release_visited(*visited);
    return walk_directory(start_path, recursive, selection, proc, user_data, *visited, *allocation_failed);
}

#scope_module

Selection :: struct {
    files: bool;
    directories: bool;
    symlinks: bool;
    follow_directory_symlinks: bool;
    names_only: bool;
}

release_visited :: (visited: *Directory_Set) {
    #if DESCRIPTOR_OS == .WINDOWS {
        error := Win.GetLastError();
        Tables.deinit(visited);
        Win.SetLastError(error);
    } else {
        release_directory_set(visited);
    }
}

Directory_Identity :: struct {
    device: u64;
    inode: u64;
    #if DESCRIPTOR_OS == .WINDOWS { high: u64; } // FILE_ID_INFO has a 128-bit identifier.
}

Directory_Set :: Tables.Table(Directory_Identity, bool, directory_hash, same_directory);

directory_hash :: (key: Directory_Identity) -> u32 { return Hash.get_hash(key); }
same_directory :: (a: Directory_Identity, b: Directory_Identity) -> bool {
    #if DESCRIPTOR_OS == .WINDOWS { if a.high != b.high return false; }
    return a.device == b.device && a.inode == b.inode;
}
first_visit :: (set: *Directory_Set, device: u64, inode: u64) -> bool {
    _, added := Tables.find_or_add(set, Directory_Identity.{device, inode});
    return added;
}

#scope_file

File_List_Collector :: struct {
    files: *[..] string;
    failed: *bool;
}

#scope_export
collect_files :: (directory: string, recursive: bool, follow_directory_symlinks: bool, allocator: Allocator) -> [..] string, bool {
    result: [..] string;
    result.allocator = allocator;
    push_allocator(allocator);
    selection := Selection.{files = true, names_only = true, follow_directory_symlinks = follow_directory_symlinks};
    failed: bool;
    collector := File_List_Collector.{files = *result, failed = *failed};
    visited: Directory_Set;
    defer release_visited(*visited);
    success := walk_directory(directory, recursive, selection, collect_file, *collector, *visited, *failed);
    if !success || failed {
        error: u32;
        #if DESCRIPTOR_OS == .WINDOWS { error = Win.GetLastError(); }
        for result free(it, allocator = allocator);
        array_free(result);
        #if DESCRIPTOR_OS == .WINDOWS { Win.SetLastError(error); }
        return .{}, false;
    }
    return result, true;
}

#scope_file
collect_file :: (info: *File_Visit_Info, collector: *File_List_Collector) {
    if info.had_error return;
    path := copy_string(info.full_name, allocator = collector.files.allocator);
    if path.data == null {
        #if DESCRIPTOR_OS == .WINDOWS { Win.SetLastError(Win.ERROR_NOT_ENOUGH_MEMORY); }
        collector.failed.* = true;
        return;
    }
    array_add(collector.files, path);
}

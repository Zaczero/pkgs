// Directory walks, copies and path resolution, on top of File.

#import "Basic";
#import "File";

#scope_file

#import "String";
Platform :: #import,file "../Platform/module.jai";
Target :: #import,file "directory.jai";
Entry :: #import,file "entry.jai";

#scope_export

File_Visit_Info :: Entry.File_Visit_Info;
copy_file :: Target.copy_file;
copy_directory :: Target.copy_directory;

is_directory :: (path: string) -> bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "directory.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.is_directory(path);
        } else {
            return Target.is_directory(path);
        }
    } else {
        return Target.is_directory(path);
    }
}

// Calls proc(*info, user_data) for each entry below start_path. Names are
// valid only during the call. A directory reached twice, through a link or
// otherwise, is walked once. Windows treats all reparse points as links.
// Following directory links affects descent and is_directory, not the
// modification_time of a reported link. A metadata lookup failure calls
// proc with had_error set and stops the walk with false.
// On Windows full_name preserves start_path and continues its last slash
// style, defaulting to backslash. Device and verbatim paths use backslashes.
// No separator is inserted after a bare drive like C:.
visit_files :: (start_path: string, recursive: bool, user_data: $Data, proc: $Visitor, visit_files := true, visit_directories := false, visit_symlinks := false, follow_directory_symlinks := false) -> bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "directory.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.visit_files(start_path, recursive, user_data, proc, visit_files, visit_directories, visit_symlinks, follow_directory_symlinks);
        } else {
            return Target.visit_files(start_path, recursive, user_data, proc, visit_files, visit_directories, visit_symlinks, follow_directory_symlinks);
        }
    } else {
        return Target.visit_files(start_path, recursive, user_data, proc, visit_files, visit_directories, visit_symlinks, follow_directory_symlinks);
    }
}

// The files below directory, as owned full paths. Directories are walked,
// not listed. Names follow visit_files spelling rules. Under #run both
// walks use the compiler host filesystem and path rules.
// Free each string and then the array.
file_list :: (directory: string, recursive := false, follow_directory_symlinks := false, allocator := context.allocator) -> [..] string, bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "directory.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.collect_files(directory, recursive, follow_directory_symlinks, allocator);
        } else {
            return Target.collect_files(directory, recursive, follow_directory_symlinks, allocator);
        }
    } else {
        return Target.collect_files(directory, recursive, follow_directory_symlinks, allocator);
    }
}

// The header excludes separators following the volume: C:foo is drive
// relative, C:/foo rooted. Windows also keeps UNC server/share and device
// volumes in the header. Elsewhere only C:/-style headers are recognized
// for compatibility, and backslashes remain filename bytes.
Path :: struct {
    words: [..] string;
    header_string: string;
    number_of_leading_slashes: int;
}

// Components borrow text except for a synthesized ".". Only the word table
// uses allocator (temporary by default). Repeated and trailing separators
// contribute no words except under the literal Windows \\?\ prefix: there
// only backslash separates words, empty components and dots are preserved.
// Reduction is lexical: it never checks for symlinks or file existence.
parse_path :: (text: string, reduce := false, allocator := temp) -> Path {
    result: Path;
    result.words.allocator = allocator;
    #if OS == .WINDOWS {
        result.header_string = path_volume_name(text);
    } else {
        if text.count >= 3 && is_alpha(text[0]) && text[1] == #char ":" && text[2] == #char "/" {
            result.header_string = slice(text, 0, 2);
        }
    }
    verbatim := path_is_verbatim(text);
    i := result.header_string.count;
    while i < text.count && word_separator(text[i], verbatim) i += 1;
    result.number_of_leading_slashes = i - result.header_string.count;
    first := i;
    while i < text.count {
        if word_separator(text[i], verbatim) {
            if i > first || verbatim array_add(*result.words, slice(text, first, i - first));
            first = i + 1;
        }
        i += 1;
    }
    if i > first || (verbatim && result.words.count > 0) {
        array_add(*result.words, slice(text, first, i - first));
    }
    if reduce reduce_words(*result);
    return result;
}

// Borrow the original strings but leave the caller's word table untouched.
reduce_path :: (path: Path, allocator := temp) -> Path {
    result := path;
    result.words = .{};
    result.words.allocator = allocator;
    array_add(*result.words, ..path.words);
    reduce_words(*result);
    return result;
}

#scope_file

word_separator :: (byte: u8, verbatim: bool) -> bool #no_context {
    #if OS == .WINDOWS {
        return byte == #char "\\" || (!verbatim && byte == #char "/");
    } else {
        return byte == #char "/";
    }
}

reduce_words :: (path: *Path) {
    #if OS == .WINDOWS {
        if path_is_verbatim(path.header_string) return;
        if path.header_string.count > 0 && path.number_of_leading_slashes > 1 path.number_of_leading_slashes = 1;
    }
    words := path.words;
    used := 0;
    for words {
        if it == "." continue;
        if it == ".." {
            if used > 0 && words[used - 1] != ".." { used -= 1; continue; }
            if path.number_of_leading_slashes > 0 continue;
        }
        words[used] = it;
        used += 1;
    }
    // A nonempty relative path can denote the current directory, unlike "".
    if used == 0 && words.count > 0 && path.number_of_leading_slashes == 0 {
        words[0] = ".";
        used = 1;
    }
    path.words.count = used;
}

#scope_export

// Return an owned spelling of the first word_count components. Zero keeps
// just the header and leading slashes. Invalid counts or allocation failure
// return the empty string.
path_to_string :: (path: Path, word_count := path.words.count, allocator := context.allocator) -> string {
    if word_count < 0 || word_count > path.words.count return "";
    slashes := path.number_of_leading_slashes;
    header := path.header_string;
    if header.count < 0 || (header.count > 0 && header.data == null) return "";
    if slashes < 0 return "";
    separator: u8 = #char "/";
    #if OS == .WINDOWS {
        // A caller can append a word to a bare UNC share or device volume.
        // Only a drive letter admits a relative first word without a slash.
        if header.count > 2 && word_count > 0 && slashes == 0 slashes = 1;
        // A slash-spelled //?/ must not become an exact verbatim prefix.
        if path_is_verbatim(header) || (header.count >= 4 && header[2] == #char "."
            && word_separator(header[3], false)) separator = #char "\\";
    }
    if slashes > S64_MAX - header.count return "";
    size := header.count + slashes;
    for i: 0..word_count-1 {
        if i > 0 {
            if size == S64_MAX return "";
            size += 1;
        }
        word := path.words[i];
        if word.count < 0 || word.count > S64_MAX - size return "";
        if word.count > 0 && word.data == null return "";
        size += word.count;
    }
    result := alloc_string(size, allocator);
    if !result return "";
    cursor := result.data;
    if header {
        memcpy(cursor, header.data, header.count);
        #if OS == .WINDOWS {
            if !path_is_verbatim(header) path_overwrite_separators(slice(result, 0, header.count), separator);
        }
        cursor += header.count;
    }
    memset(cursor, separator, slashes);
    cursor += slashes;
    for i: 0..word_count-1 {
        if i > 0 { cursor.* = separator; cursor += 1; }
        word := path.words[i];
        if word.count > 0 memcpy(cursor, word.data, word.count);
        cursor += word.count;
    }
    return result;
}

// Deep copy, independent of the source bytes and word table. Release the
// unmodified result with free_permanent, not a borrowed parse_path result.
copy_to_permanent :: (path: Path, allocator := context.allocator) -> Path {
    result: Path;
    result.words.allocator = allocator;
    result.number_of_leading_slashes = path.number_of_leading_slashes;
    result.header_string = copy_string(path.header_string, allocator);
    if result.header_string.count != path.header_string.count return .{};
    array_reserve(*result.words, path.words.count);
    for path.words {
        word := copy_string(it, allocator);
        if word.count != it.count { free_permanent(result); return .{}; }
        array_add(*result.words, word);
    }
    return result;
}

free_permanent :: (path: Path) {
    free(path.header_string, path.words.allocator);
    for path.words free(it, path.words.allocator);
    array_free(path.words);
}

path_contains :: (path: Path, words: [] string) -> bool {
    if words.count > path.words.count return false;
    for first: 0..path.words.count - words.count {
        i: s64;
        while i < words.count && path.words[first + i] == words[i] i += 1;
        if i == words.count return true;
    }
    return false;
}

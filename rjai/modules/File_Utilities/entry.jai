#scope_file
#import "Basic";

#scope_export
// The callback sees the same type regardless of which ABI enumerates entries.
File_Visit_Info :: struct {
    short_name: string;
    full_name: string;
    is_directory: bool;
    is_symlink: bool;
    is_regular: bool;
    // The entry's metadata or the requested link target could not be read.
    had_error: bool;
    // For a directory in a recursive walk: the visitor may clear it to skip
    // the directory's contents.
    descend_into_directory: bool;
    // Entry's own last write, including for links. Valid when !had_error.
    modification_time: Apollo_Time;
}

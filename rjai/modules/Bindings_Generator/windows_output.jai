// Win32 publication uses the same builder stream and descriptor contract as
// POSIX. Require stable directory and link names until the same-volume move.
#scope_file
#import "Basic";
#import "String";
#import "File";
W :: #import "Windows";
Utf :: #import "Windows_Utf8";

#scope_module

// Temporary absolute name, without resolving symlinks or requiring existence.
windows_full_path :: (path: string) -> string {
    if !path {
        W.SetLastError(W.ERROR_INVALID_NAME);
        return "";
    }
    wide, ok := Utf.utf8_to_wide(path,, temp);
    if !ok return "";
    capacity := W.GetFullPathNameW(wide, 0, null, null);
    if !capacity return "";
    data := cast(*u16) talloc(cast(s64) capacity * 2);
    if !data {
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return "";
    }
    count := W.GetFullPathNameW(wide, capacity, data, null);
    if !count return "";
    if count >= capacity {
        W.SetLastError(W.ERROR_INSUFFICIENT_BUFFER);
        return "";
    }
    result, converted := Utf.wide_to_utf8(data, xx count, temp);
    if !converted return "";
    return result;
}

write_generated_output :: (
    output_filename: string,
    builder: *String_Builder,
    normalize_final_newline := false,
) -> Output_Publication_Result {
    if !builder || builder.failed return .NOT_PUBLISHED;
    if publish_windows_output(output_filename, builder, normalize_final_newline) return .PUBLISHED;
    error := W.GetLastError();
    log_error("Could not publish bindings to % (Windows error %).", output_filename, error);
    W.SetLastError(error);
    return .NOT_PUBLISHED;
}

#scope_file
publish_windows_output :: (path: string, builder: *String_Builder, normalize: bool) -> bool {
    destination := windows_full_path(path);
    if !destination return false;
    name, ok := Utf.utf8_to_wide(destination,, temp);
    if !ok return false;
    attributes := W.GetFileAttributesW(name);
    if attributes == W.INVALID_FILE_ATTRIBUTES {
        if W.GetLastError() != W.ERROR_FILE_NOT_FOUND return false;
    } else {
        // Follow existing links; never replace the link itself when the
        // target is missing or inaccessible. Require write admission too.
        resolved, found := get_absolute_path(destination, allocator = temp);
        if !found return false;
        destination = resolved;
        name, ok = Utf.utf8_to_wide(destination,, temp);
        if !ok return false;
        admission := open_wide_file_descriptor(name, W.GENERIC_WRITE, W.OPEN_EXISTING, 0);
        if admission == null return false;
        if !close_file_descriptor(admission, true) return false;
    }
    leaf := path_filename(destination);
    if !leaf || contains(leaf, ":") {
        W.SetLastError(W.ERROR_INVALID_NAME);
        return false;
    }
    // Pick a different initial byte even on case-insensitive volumes.
    prefix := ifx leaf[0] == #char "." then "_" else ".";
    directory := path_strip_filename(destination);
    attempt: u32;
    while true {
        candidate := tprint("%%jai-bindings-%-%.tmp", directory, prefix,
            formatInt(W.GetCurrentProcessId(), digits_per_comma = 0), formatInt(attempt, digits_per_comma = 0));
        if !candidate {
            W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
            return false;
        }
        stage, converted := Utf.utf8_to_wide(candidate,, temp);
        if !converted return false;
        fd := open_wide_file_descriptor(stage, W.GENERIC_WRITE, W.CREATE_NEW, W.FILE_ATTRIBUTE_NORMAL);
        if fd == null {
            if W.GetLastError() != W.ERROR_FILE_EXISTS || attempt == 0xffffffff return false;
            attempt += 1;
            continue;
        }
        written := write_generated_bytes(fd, builder, normalize);
        if close_file_descriptor(fd, written) && file_move(candidate, destination) return true;
        error := W.GetLastError();
        if W.DeleteFileW(stage) == .FALSE log_error("Could not remove % (Windows error %).", candidate, W.GetLastError());
        W.SetLastError(error);
        return false;
    }
}

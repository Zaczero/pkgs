// Run from a fresh working directory with: jai run native_file.jai
#import "Basic";
F :: #import "File";
S :: #import "String";
#if OS == .WINDOWS {
    W :: #import "Windows";
    Utf :: #import "Windows_Utf8";
    kernel32 :: #system_library "kernel32";
    GetHandleInformation :: (handle: W.HANDLE, flags: *u32) -> W.BOOL #foreign kernel32;
    #assert size_of(F.File) == size_of(W.HANDLE);
}

require :: (ok: bool, loc := #caller_location) {
    if !ok {
        print("File check failed at line %\n", loc.line_number);
        exit(1);
    }
}

exercise :: () {
    root := "File test 中🙂";
    nested := "File test 中🙂/nested";
    path := "File test 中🙂/nested/é.bin";
    destination := "File test 中🙂/moved.bin";
    require(!F.file_exists(root));
    require(!F.make_directory_if_it_does_not_exist(nested));
    require(F.make_directory_if_it_does_not_exist(nested, recursive = true));
    require(F.make_directory_if_it_does_not_exist(nested));
    #if OS == .WINDOWS {
        require(F.make_directory_if_it_does_not_exist("File test 中🙂\\nested\\"));
    }
    missing, found := F.file_open(path, log_errors = false);
    #if OS == .WINDOWS {
        error := W.GetLastError();
        require(error == W.ERROR_FILE_NOT_FOUND);
    }
    require(!found && missing.handle == null);
    F.file_close(*missing);
    file, ok := F.file_open(path, for_writing = true);
    require(ok && file.handle != null);
    #if OS == .WINDOWS {
        flags: u32;
        HANDLE_FLAG_INHERIT :: 1;
        require(GetHandleInformation(file.handle, *flags) != .FALSE && !(flags & HANDLE_FLAG_INHERIT));
    }
    require(F.file_write(*file, "A\0B"));
    require(!F.file_set_position(file, -1));
    length, measured := F.file_length(file);
    position, told := F.file_current_position(file);
    require(measured && told && length == 3 && position == length);
    // A wide seek alone must not extend the file.
    require(F.file_set_position(file, 0x1_0000_0001));
    position, told = F.file_current_position(file);
    length, measured = F.file_length(file);
    require(told && position == 0x1_0000_0001 && measured && length == 3);
    require(F.file_set_position(file, 0));
    buffer: [8] u8;
    read, count := F.file_read(file, buffer.data, buffer.count);
    require(read && count == 3 && to_string(buffer.data, count) == "A\0B");
    read, count = F.file_read(file, buffer.data, buffer.count);
    require(read && count == 0);
    F.file_close(*file);
    require(file.handle == null);
    F.file_close(*file);

    #if OS == .WINDOWS {
        wide, valid := Utf.utf8_to_wide(path,, temp);
        require(valid);
        exclusive := W.CreateFileW(wide, W.GENERIC_READ, 0, null, W.OPEN_EXISTING, 0, null);
        require(exclusive != W.INVALID_HANDLE_VALUE);
        blocked, opened := F.file_open(path, log_errors = false);
        sharing_error := W.GetLastError();
        require(!opened && blocked.handle == null && sharing_error == W.ERROR_SHARING_VIOLATION);
        require(W.CloseHandle(exclusive) != .FALSE);
    }
    kept, reopened := F.file_open(path, for_writing = true, keep_existing_content = true);
    require(reopened);
    position, told = F.file_current_position(kept);
    require(told && position == 0);
    require(F.file_set_position(kept, length));
    suffix := "CD";
    require(F.file_write(*kept, suffix.data, length = suffix.count));
    length, measured = F.file_length(kept);
    require(measured && length == 5);
    reader, shared := F.file_open(path);
    require(shared);
    F.file_close(*kept);
    invalid := F.write_entire_file("File test 中🙂/nested/é.bin\0wrong", "corrupt");
    #if OS == .WINDOWS {
        invalid_error := W.GetLastError();
        require(invalid_error == W.ERROR_INVALID_NAME);
    }
    require(!invalid);
    require(!F.make_directory_if_it_does_not_exist(path));
    absolute, resolved := F.get_absolute_path(path);
    require(resolved && S.is_absolute_path(absolute) && F.file_exists(absolute));
    free(absolute.data);
    timestamp, size, stat_ok := F.file_modtime_and_size(path);
    require(stat_ok && size == 5 && timestamp > APOLLO_TIME_FOR_JAN_1_1970);
    staged := "File test 中🙂/staged.bin";
    publish :: F.atomic_file_replace_or_just_rename_if_destination_file_does_not_exist;
    require(F.write_entire_file(staged, "first"));
    require(publish(staged, destination));
    require(!F.file_exists(staged));
    require(F.write_entire_file(staged, "old"));
    require(publish(staged, destination, log_errors = true));
    require(!publish(staged, destination, log_errors = false));
    previous, present := F.read_entire_file(destination);
    require(present && previous == "old");
    free(previous);
    require(F.file_move(path, destination));
    require(!F.file_exists(path));
    read, count = F.file_read(reader, buffer.data, buffer.count);
    require(read && count == 5 && to_string(buffer.data, count) == "A\0BCD");
    wrote := F.file_write(*reader, "!");
    #if OS == .WINDOWS {
        denied := W.GetLastError();
        require(denied == W.ERROR_ACCESS_DENIED);
    }
    require(!wrote);
    F.file_close(*reader);
    data, loaded := F.read_entire_file(destination, zero_terminated = true);
    require(loaded && data == "A\0BCD" && data.data[data.count] == 0);
    free(data.data);

    builder: String_Builder;
    append(*builder, "new");
    require(F.write_entire_file(destination, *builder, do_reset = false));
    require(builder_string_length(*builder) == 3);
    truncated, replaced := F.file_open(destination, for_writing = true);
    require(replaced);
    length, measured = F.file_length(truncated);
    require(measured && length == 0);
    require(F.file_write(*truncated, *builder) && builder_string_length(*builder) == 0);
    F.file_close(*truncated);
    data, loaded = F.read_entire_file(destination);
    require(loaded && data == "new");
    free(data.data);
    require(F.write_entire_file(destination, ""));
    data, loaded = F.read_entire_file(destination, zero_terminated = true);
    require(loaded && data.count == 0 && data.data[0] == 0);
    free(data.data);
    require(F.file_delete(destination));
    require(F.delete_directory(nested));
    require(F.delete_directory(root));
}

#run exercise();
main :: () { exercise(); print("File OK\n"); }

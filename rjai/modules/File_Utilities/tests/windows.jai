// Run on a fresh NTFS working directory with: jai run windows.jai
#import "Basic";
F :: #import "File";
U :: #import "File_Utilities";
W :: #import "Windows";
Utf :: #import "Windows_Utf8";
kernel32 :: #system_library "kernel32";
CreateHardLinkW :: (link: *u16, existing: *u16, security: *W.SECURITY_ATTRIBUTES) -> W.BOOL #foreign kernel32;

require :: (ok: bool, loc := #caller_location) {
    if !ok {
        error := W.GetLastError();
        print("File_Utilities check failed at line %, last error %\n", loc.line_number, error);
        exit(1);
    }
}

check_contents :: (path: string, value: string) {
    contents, ok := F.read_entire_file(path);
    require(ok && contents == value);
    free(contents);
}

prune :: (info: *U.File_Visit_Info, calls: *int) {
    require(!info.had_error && info.is_directory && info.descend_into_directory);
    require(info.short_name == "中🙂" && info.full_name == "source/中🙂");
    info.descend_into_directory = false;
    calls.* += 1;
}

exercise :: () {
    source := "source/中🙂/é.txt";
    target := "target/中🙂/é.txt";
    require(!F.file_exists("source") && !F.file_exists("target"));
    require(!U.copy_file("missing", target));
    require(W.GetLastError() == W.ERROR_FILE_NOT_FOUND);
    require(F.make_directory_if_it_does_not_exist("source/中🙂", recursive = true));
    require(F.write_entire_file(source, "abc"));
    calls: int;
    require(U.visit_files("source/", true, *calls, prune, visit_directories = true));
    require(calls == 1);
    // Use this directory's actual volume and verify a reopened verbatim name.
    cwd := get_working_directory();
    require(cwd.count > 2);
    defer free(cwd);
    if cwd[1] == #char ":" {
        prefix := tprint("%%\\source", "\\\\?\\", cwd);
        entries, success := U.file_list(prefix, recursive = true);
        require(success && entries.count == 1 && entries[0] == tprint("%\\中🙂\\é.txt", prefix));
        check_contents(entries[0], "abc");
        for entries free(it);
        array_free(entries);
    }
    require(!U.copy_directory("source", "SOURCE/."));
    require(!U.copy_directory("source", "source/中🙂"));
    require(!U.copy_directory("source/中🙂", "source"));
    require(U.copy_directory("source", "target"));
    require(U.is_directory("target") && !U.is_directory(target));
    check_contents(target, "abc");
    require(F.write_entire_file(target, "longer than abc"));
    require(U.copy_directory("source", "target"));
    check_contents(target, "abc");
    files, ok := U.file_list("target", recursive = true);
    require(ok && files.count == 1 && files[0] == "target\\中🙂\\é.txt");
    for files free(it);
    array_free(files);
    require(F.file_delete(target));
    link, good := Utf.utf8_to_wide(target,, temp);
    require(good);
    existing, converted := Utf.utf8_to_wide(source,, temp);
    require(converted && CreateHardLinkW(link, existing, null) != .FALSE);
    require(!U.copy_file(source, target));
    require(!U.copy_directory("source", "target"));
    check_contents(source, "abc");
    require(F.file_delete(target));
    require(F.file_delete(source));
    require(F.delete_directory("target/中🙂") && F.delete_directory("target"));
    require(F.delete_directory("source/中🙂") && F.delete_directory("source"));
}

#run exercise();
main :: () { exercise(); print("File_Utilities OK\n"); }

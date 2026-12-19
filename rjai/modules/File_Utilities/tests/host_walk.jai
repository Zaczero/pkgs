// Build and run with just walk/中/one.bin containing the five bytes asset
// below walk/. For a cross-build repeat main with the same tree on target.
#import "Basic";
U :: #import "File_Utilities";
F :: #import "File";
Platform :: #import "Platform";

prune :: (info: *U.File_Visit_Info, calls: *int) {
    calls.* += 1;
    if info.full_name != "./walk/中" || info.short_name != "中" || !info.is_directory || !info.descend_into_directory {
        info.had_error = true;
        return;
    }
    info.descend_into_directory = false;
}

check_list :: (path: string, expected: string) -> bool {
    files, ok := U.file_list(path, recursive = true);
    if !ok return false;
    defer array_free(files);
    defer for files free(it);
    return files.count == 1 && files[0] == expected;
}

check_walk :: (windows: bool) -> bool {
    if !U.is_directory("walk/中") || U.is_directory("walk/中/one.bin") return false;
    calls: int;
    if !U.visit_files("./walk", true, *calls, prune, visit_directories = true) || calls != 1 return false;
    _, accepted := U.file_list("walk\0other");
    if accepted return false;

    expected := ifx windows then "walk\\中\\one.bin" else "walk/中/one.bin";
    if !check_list("walk", expected) return false;
    if !check_list("./walk", "./walk/中/one.bin") return false;
    if !check_list("walk/", "walk/中/one.bin") return false;
    if windows {
        if !check_list("walk\\", "walk\\中\\one.bin") return false;
        if !check_list(".\\./walk", ".\\./walk/中/one.bin") return false;
        if !check_list("./.\\walk", "./.\\walk\\中\\one.bin") return false;
    }

    direct, listed := U.file_list(tprint("%/../中/", "walk/中"));
    if !listed return false;
    defer array_free(direct);
    defer for direct free(it);
    if direct.count != 1 || direct[0] != "walk/中/../中/one.bin" return false;
    bytes, read_ok := F.read_entire_file(direct[0]);
    if !read_ok return false;
    defer free(bytes);
    return bytes == "asset";
}

host_walk_ok :: #run check_walk(Platform.HOST_OS == .WINDOWS);
#assert host_walk_ok;
main :: () -> s32 {
    if !check_walk(OS == .WINDOWS) return 1;
    return 0;
}

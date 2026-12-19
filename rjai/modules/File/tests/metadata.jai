// Use the host_walk fixture on both machines: walk/中/one.bin holds asset.
#import "Basic";
U :: #import "File_Utilities";
F :: #import "File";

check_metadata :: () -> bool {
    if !F.file_exists("walk/中") || !U.is_directory("walk/中") return false;
    files, ok := U.file_list("walk", recursive = true);
    if !ok return false;
    defer array_free(files);
    defer for files free(it);
    if files.count != 1 || !F.file_exists(files[0]) return false;
    timestamp, size, found := F.file_modtime_and_size(files[0]);
    if !found || size != 5 || !(timestamp > APOLLO_TIME_FOR_JAN_1_1970) return false;
    if F.file_exists("walk/中/one.bin\0tail") return false;
    _, _, accepted := F.file_modtime_and_size("walk/中/one.bin\0tail");
    return !accepted;
}

host_ok :: #run check_metadata();
#assert host_ok;
main :: () -> s32 {
    if !check_metadata() return 1;
    return 0;
}

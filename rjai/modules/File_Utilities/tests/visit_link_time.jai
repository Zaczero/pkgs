// Build and run where links are supported. links/ contains only a dangling
// link named dangling with its own Unix mtime set to 1700000002.625.
#import "Basic";
#import "File_Utilities";

Observation :: struct {
    count: int;
    failed: bool;
    stamp: Apollo_Time;
}
observe :: (info: *File_Visit_Info, seen: *Observation) {
    if !info.is_symlink || info.short_name != "dangling" return;
    seen.count += 1;
    seen.failed = info.had_error;
    if !info.had_error seen.stamp = info.modification_time;
    info.had_error = false;  // A callback cannot turn failed metadata into success.
}

check_link :: () -> bool {
    seen: Observation;
    if !visit_files("links", false, *seen, observe, visit_symlinks = true) return false;
    if seen.count != 1 || seen.failed return false;
    expected := APOLLO_TIME_FOR_JAN_1_1970 + seconds_to_apollo(1_700_000_002) + milliseconds_to_apollo(625);
    if !(seen.stamp == expected) return false;
    followed: Observation;
    if visit_files("links", true, *followed, observe, visit_symlinks = true, follow_directory_symlinks = true) return false;
    return followed.count == 1 && followed.failed;
}

host_link_ok :: #run check_link();
#assert host_link_ok;
main :: () -> s32 {
    if !check_link() return 1;
    return 0;
}

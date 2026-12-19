// Build and run with times/ containing just a file and directory named
// file and dir. Set Unix mtimes to 1700000000.123456 and 1700000001.875
// respectively, after creating the entries. Use a high-resolution volume.
#import "Basic";
#import "File_Utilities";

Record :: struct { modtime: Apollo_Time; }
record :: (item: *File_Visit_Info, rows: *[..] Record) {
    array_add(rows, Record.{modtime = item.modification_time});
}

check_times :: () -> bool {
    rows: [..] Record;
    defer array_free(rows);
    if !visit_files("times", false, *rows, record, visit_files = false, visit_directories = true) return false;
    if rows.count != 1 return false;
    if !visit_files("times", false, *rows, record) || rows.count != 2 return false;
    base := APOLLO_TIME_FOR_JAN_1_1970 + seconds_to_apollo(1_700_000_000);
    return rows[0].modtime == base + milliseconds_to_apollo(1875)
        && rows[1].modtime == base + microseconds_to_apollo(123456);
}

host_times_ok :: #run check_times();
#assert host_times_ok;
main :: () -> s32 {
    if !check_times() return 1;
    return 0;
}

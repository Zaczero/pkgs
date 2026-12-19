// Build in an empty directory; inspect é host.bin, then run the linked
// program in a separate empty directory and inspect é target.bin.
#import "Basic";
F :: #import "File";
Platform :: #import "Platform";

matches_file :: (path: string, expected: string) -> bool {
    bytes, ok := F.read_entire_file(path);
    if !ok return false;
    defer free(bytes.data);
    return bytes == expected;
}

write_stream :: (path: string, builder: *String_Builder, do_reset: bool) -> bool {
    file, ok := F.file_open(path, for_writing = true);
    if !ok return false;
    defer F.file_close(*file);
    return F.file_write(*file, builder, do_reset);
}

round_trip :: (path: string, marker: string) -> bool {
    if !F.write_entire_file(path, "longer than either marker") return false;
    if !F.write_entire_file(path, "") return false;
    empty, ok := F.read_entire_file(path, zero_terminated = true);
    if !ok return false;
    defer free(empty.data);
    if empty.count != 0 || !empty.data || empty.data[0] != 0 return false;

    builder: String_Builder;
    defer reset(*builder);
    // Distinct bytes before and after embedded NULs in both inline and overflow storage.
    data: [9001] u8;
    for 0..data.count-1 data[it] = cast(u8) (it % 251);
    expected: string;
    expected.data = data.data;
    expected.count = data.count - 1;
    append(*builder, expected);
    if !F.write_entire_file(path, *builder, do_reset = false) return false;
    if builder_string_length(*builder) != expected.count || !matches_file(path, expected) return false;
    append(*builder, data[expected.count]);
    expected.count += 1;
    if !F.write_entire_file(path, *builder) return false;
    if builder_string_length(*builder) != 0 || !matches_file(path, expected) return false;

    #if !Platform.IS_CROSS {
        expected.count -= 1;
        append(*builder, expected);
        if !write_stream(path, *builder, false) return false;
        if builder_string_length(*builder) != expected.count || !matches_file(path, expected) return false;
        append(*builder, data[expected.count]);
        expected.count += 1;
        if !write_stream(path, *builder, true) return false;
        if builder_string_length(*builder) != 0 || !matches_file(path, expected) return false;
    }

    append(*builder, marker);
    if !F.write_entire_file(path, *builder, do_reset = false) return false;
    if builder_string_length(*builder) != marker.count return false;
    if !F.write_entire_file(path, *builder) || builder_string_length(*builder) != 0 return false;
    if F.write_entire_file(path, cast(*void) null, 1) return false;
    if F.write_entire_file("invalid\0name", marker) return false;
    _, opened := F.read_entire_file("invalid\0name", log_errors = false);
    if opened return false;
    bytes, loaded := F.read_entire_file(path, allocator = context.allocator, zero_terminated = true);
    if !loaded return false;
    defer free(bytes.data);
    return bytes == marker && bytes.data[bytes.count] == 0;
}

host_ok :: #run round_trip("é host.bin", "H\0中");
#assert host_ok;
main :: () -> s32 {
    if !round_trip("é target.bin", "T\0中") return 1;
    return 0;
}

#import "Compiler";
make :: (index: Data_Segment_Index) -> []u8 {
    source: [2]u8;
    source[1] = 12;
    result := add_global_data(source, index);
    result[1] = 19;
    return result;
}
a: []u8 = #run make(.WRITABLE);
b: []u8 = #run make(.WRITABLE);
c: []u8 = #run make(.WRITABLE_NO_RESET);
#no_reset placed: []u8;
#run {
    section, supported := add_data_segment(".jai_test", .READ);
    duplicate, again := add_data_segment(".jai_test", .READ);
    if !supported || !again || section != duplicate compiler_report("wrong segment token");
    if a.data == b.data || a[1] != 19 compiler_report("lost live Compiler allocation");
    source: [1]u8;
    source[0] = 11;
    placed = add_global_data(source, .USER_SEGMENT, section);
    placed[0] = 0;
}
#program_export "main" main :: () -> s32 #c_call {
    if a.data == b.data return 1;
    return cast(s32) placed[0] + cast(s32) a[1] + cast(s32) c[1];
}

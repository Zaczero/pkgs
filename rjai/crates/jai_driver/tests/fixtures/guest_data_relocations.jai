#import "Compiler";
Callback :: #type () -> s32 #no_context;
#no_context initial :: () -> s32 { return 31; }
#no_context changed :: () -> s32 { return 99; }
#no_reset kept: [1]u8 = .[7];
ordinary: [1]u8 = .[7];
only_relocation: [2]u8 = .[4, 17];
make :: () -> []u8 {
    source: [40]u8;
    (cast(**u8) *source[0]).* = *kept[0];
    (cast(**u8) *source[8]).* = *ordinary[0];
    (cast(*Callback) *source[16]).* = initial;
    (cast(**u8) *source[24]).* = *only_relocation[1];
    (cast(*Type) *source[32]).* = string;
    result := add_global_data(source, .WRITABLE);
    (cast(**u8) result.data).* = *ordinary[0];
    (cast(**u8) (result.data + 8)).* = *kept[0];
    (cast(*Callback) (result.data + 16)).* = changed;
    kept[0] = 9;
    ordinary[0] = 9;
    return result;
}
data: []u8 = #run make();
#program_export "main" main :: () -> s32 #c_call {
    kept_pointer := (cast(**u8) data.data).*;
    ordinary_pointer := (cast(**u8) (data.data + 8)).*;
    if kept_pointer != *kept[0] || ordinary_pointer != *ordinary[0] return 1;
    if kept_pointer.* != 9 || ordinary_pointer.* != 7 return 2;
    callback := (cast(*Callback) (data.data + 16)).*;
    if (cast(**u8) (data.data + 24)).*.* != 17 return 3;
    if (cast(*Type) (data.data + 32)).* != string return 4;
    return callback();
}

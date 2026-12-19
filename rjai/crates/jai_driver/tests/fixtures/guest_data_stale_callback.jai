#import "Compiler";
Callback :: #type () -> s32 #no_context;
#no_context selected :: () -> s32 { return 61; } @selected
#no_context donor :: () -> s32 { return 82; } @selected
make :: () -> []u8 {
    bytes: [8]u8;
    (cast(*Callback) *bytes[0]).* = selected;
    return add_global_data(bytes);
}
#no_reset data: []u8;
#run { data = make(); }
#program_export "main" main :: () -> s32 #c_call { callback := (cast(*Callback) data.data).*; return callback(); }

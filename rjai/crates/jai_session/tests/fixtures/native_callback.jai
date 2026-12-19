libc :: #system_library "libc";
Record :: struct { payload: s32; }
puts :: (text: *u8) -> s32 #c_call #foreign libc "puts";
seed :: () -> s32 #no_context { return 20; }
answer :: #run seed();
leaf :: () -> s32 #no_context { return answer + 2; }
callback: () -> s32 #no_context = leaf;

#program_export "main" main :: () -> s32 #c_call {
    message := "native callback";
    puts(message.data);
    record := Record.{answer};
    return record.payload + callback() - 42;
}

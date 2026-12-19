// jai run hosted.jai -q -- "" "héllo 🌏"
// Expect stdout "hello héllo 🌏\n" and status 37.
#import "Basic";
Runtime :: #import "Runtime_Support";

#run {
    seed := Runtime.runtime_hash_seed();
    assert(seed[0] == 0x0706050403020100 && seed[1] == 0x0f0e0d0c0b0a0908);
    args := get_command_line_arguments();
    assert(args.count > 0);
    array_free(args);
}

main :: () -> s32 {
    if context.thread_index != 0 || !context.allocator.proc return 1;
    storage := context.temporary_storage;
    if !storage || !storage.data || storage.size != TEMPORARY_STORAGE_SIZE return 2;
    if storage.original_data != storage.data || storage.original_size != storage.size return 11;
    if (cast(u64) storage.data & 63) != 0 return 3;

    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 3 || args[1] != "" || args[2] != "héllo 🌏" return 4;
    if __command_line_arguments.data[args.count] != null return 5;
    if args[2].data != __command_line_arguments[2] return 6;

    first := Runtime.runtime_hash_seed();
    next := Runtime.runtime_hash_seed();
    if first[0] != next[0] || first[1] != next[1] return 7;
    if !first[0] && !first[1] return 8;
    if first[0] == 0x0706050403020100 && first[1] == 0x0f0e0d0c0b0a0908 return 9;

    greeting := tprint("hello %", args[2]);
    if greeting != "hello héllo 🌏" return 10;
    print("%\n", greeting);
    return 37;
}

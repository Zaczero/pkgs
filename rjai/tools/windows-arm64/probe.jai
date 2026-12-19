#import "Basic";
#import "Thread";
F :: #import "File";
W :: #import "Windows";
#assert OS == .WINDOWS && CPU == .ARM64;

peer :: #library "peer.lib";
Pair :: struct { x, y: u64; }
Triple :: struct { x, y, z: float64; }
check_split :: (a: u64, b: u64, c: u64, d: u64, e: u64, f: u64, g: u64, tail: ..Any) -> s32 #foreign peer;
fixed_hfa :: (value: Triple, callback: #type (value: Triple) -> Triple #c_call) -> Triple #foreign peer;
variadic_hfa :: (offset: float64, value: Triple, tail: ..Any) -> Triple #foreign peer;
reverse :: (value: Triple) -> Triple #c_call { return .{value.z, value.y, value.x}; }

worker :: (thread: *Thread) -> s64 {
    if !talloc(20000) return -1;
    return cast(s64) W.GetCurrentThreadId();
}

main :: () {
    args := get_command_line_arguments();
    if args.count != 2 || args[1] != "試験 🙂.bin" exit(1);
    if !F.write_entire_file(args[1], "é\0中\n") exit(2);
    bytes, ok := F.read_entire_file(args[1]);
    if !ok || bytes != "é\0中\n" exit(3);
    defer free(bytes.data);
    // Dynamic divisor; the quotient does not fit in 64 bits.
    wide := cast(u128) 1 << 100;
    if wide / cast(u128) bytes.count != 181092942889747057356671886482 exit(4);

    thread: Thread;
    if !thread_init(*thread, worker) exit(5);
    defer thread_deinit(*thread);
    if !thread_start(*thread) || !thread_is_done(*thread, 5000) exit(6);
    if thread.return_value <= 0 || thread.return_value == cast(s64) W.GetCurrentThreadId() exit(7);

    pair := Pair.{0x1122334455667788, 0x8877665544332211};
    if check_split(1, 2, 3, 4, 5, 6, 7, pair, cast(u64) 10) != 1 exit(8);
    t := fixed_hfa(.{1, 2, 4}, reverse);
    if t.x != 4 || t.y != 2 || t.z != 1 exit(9);
    r := variadic_hfa(0.5, t);
    if r.x != 4 || r.y != 2 || r.z != 1.5 exit(10);
    write_string(bytes);
    write_string(args[1], to_standard_error = true);
}

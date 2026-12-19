// Negative native control. Run as a child: the write must fault, not return.
#import "Basic";
U :: #import "Unmapping_Allocator";
main :: () -> s32 {
    p := cast(*u8)alloc(17, U.get_unmapping_allocator());
    if !p return 1;
    p[16] = 3;
    p[32] = 4;
    print("guard write survived: %\n", p[32]);
    return cast(s32)p[32];
}

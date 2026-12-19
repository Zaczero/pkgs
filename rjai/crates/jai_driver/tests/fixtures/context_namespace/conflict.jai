A :: #import "Provider" (N = 41);
B :: #import "Provider" (N = 43);
main :: () -> s32 { return A.read_here() + B.read_here(); }

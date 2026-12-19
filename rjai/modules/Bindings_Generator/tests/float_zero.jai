#import "Basic";
#load "module.jai";

main :: () {
    for width: u8.[32, 64] {
        one: u64 = ifx width == 32 then 0x3f800000 else 0x3ff0000000000000;
        sign: u64 = ifx width == 32 then 0x80000000 else 0x8000000000000000;
        cancelled := c_float_add(width, one, one | sign);
        reverse := c_float_add(width, one | sign, one);
        subnormal := c_float_add(width, 1, 1 | sign);
        negative_zero := c_float_add(width, sign, sign);
        mixed_zero := c_float_add(width, 0, sign);
        assert(cancelled.bits == 0 && cancelled.flags == 0);
        assert(reverse.bits == 0 && reverse.flags == 0);
        assert(subnormal.bits == 0 && subnormal.flags == 0);
        assert(negative_zero.bits == sign && negative_zero.flags == 0);
        assert(mixed_zero.bits == 0 && mixed_zero.flags == 0);
    }
    print("C floating cancellation preserves zero signs\n");
}

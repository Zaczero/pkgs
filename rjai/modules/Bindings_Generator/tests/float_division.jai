#import "Basic";
#load "module.jai";

main :: () {
    for width: u8.[32, 64] {
        one: u64 = ifx width == 32 then 0x3f800000 else 0x3ff0000000000000;
        two: u64 = ifx width == 32 then 0x40000000 else 0x4000000000000000;
        half: u64 = ifx width == 32 then 0x3f000000 else 0x3fe0000000000000;
        one_and_half: u64 = ifx width == 32 then 0x3fc00000 else 0x3ff8000000000000;
        two_thirds: u64 = ifx width == 32 then 0x3f2aaaab else 0x3fe5555555555555;
        sign: u64 = ifx width == 32 then 0x80000000 else 0x8000000000000000;
        infinity: u64 = ifx width == 32 then 0x7f800000 else 0x7ff0000000000000;
        exact := c_float_divide(width, one, two);
        negative := c_float_divide(width, one | sign, two);
        ratio_below_one := c_float_divide(width, one, one_and_half);
        subnormal := c_float_divide(width, 2, two);
        negative_zero := c_float_divide(width, sign, one);
        by_zero := c_float_divide(width, one, 0);
        assert(exact.bits == half && exact.flags == 0);
        assert(negative.bits == (half | sign) && negative.flags == 0);
        assert(ratio_below_one.bits == two_thirds && ratio_below_one.flags == .INEXACT);
        assert(subnormal.bits == 1 && subnormal.flags == 0);
        assert(negative_zero.bits == sign && negative_zero.flags == 0);
        assert(by_zero.bits == infinity && by_zero.flags == .DIV_BY_ZERO);
    }
    print("C floating division preserves exponent widths\n");
}

#import "Basic";
#load "module.jai";

Integer_Flags_Case :: struct {
    width: u8;
    rank: C_Integer_Rank;
    flags: Number_Flags;
}

main :: () {
    for test: Integer_Flags_Case.[
        .{8, .CHAR, ._8BIT},
        .{16, .SHORT, ._16BIT},
        .{32, .INT, ._32BIT},
        .{64, .LONG_LONG, ._64BIT},
    ] {
        integer: C_Integer_Type = .{
            rank = test.rank,
            rank_known = true,
            width = test.width,
        };
        unsigned_flags, unsigned_valid := cx_integer_emitted_flags(integer);
        assert(unsigned_valid && unsigned_flags == test.flags);
        integer.is_signed = true;
        signed_flags, signed_valid := cx_integer_emitted_flags(integer);
        assert(signed_valid && signed_flags == (test.flags | .SIGNED));
        integer.rank_known = false;
        unknown_flags, unknown_valid := cx_integer_emitted_flags(integer);
        assert(!unknown_valid && unknown_flags == 0);
    }
    for width: u8.[0, 128] {
        unsupported: C_Integer_Type = .{rank = .INT, rank_known = true, width = width};
        flags, valid := cx_integer_emitted_flags(unsupported);
        assert(!valid && flags == 0);
    }
    print("C integer emission flags preserve widths and signs\n");
}

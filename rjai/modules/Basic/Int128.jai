#scope_export

S128 :: struct {
    low: u64;
    high: s64;
}

U128 :: struct {
    low: u64;
    high: u64;
}

S128_ERROR :: S128.{0xffff_ffff_ffff_ffff, -1};
U128_ERROR :: U128.{0xffff_ffff_ffff_ffff, 0xffff_ffff_ffff_ffff};

to_s128 :: (a: $T) -> S128
#modify {
    return (cast(*Type_Info) T).type == .INTEGER;
} {
    // Unsigned integers zero-extend; signed integers sign-extend.
    info := cast(*Type_Info_Integer) T;
    high: s64;
    if info.signed && a < 0 high = -1;
    return .{cast,no_check(u64) a, high};
}

to_u128 :: (a: $T) -> U128
#modify {
    return T == u8 || T == u16 || T == u32 || T == u64;
} {
    return .{a, 0};
}

operator == :: (a: S128, b: S128) -> bool {
    return a.low == b.low && a.high == b.high;
}

operator == :: (a: U128, b: U128) -> bool {
    return a.low == b.low && a.high == b.high;
}

operator ! :: (a: S128) -> bool {
    return a.low == 0 && a.high == 0;
}

operator ! :: (a: U128) -> bool {
    return a.low == 0 && a.high == 0;
}

operator + :: (a: U128, b: U128) -> U128 {
    low, carry := int128_add_word(a.low, b.low);
    high, _ := int128_add_word(a.high, b.high);
    high, _ = int128_add_word(high, carry);
    return .{low, high};
}

operator + :: (a: S128, b: S128) -> S128 {
    return cast,force(S128) (cast,force(U128) a + cast,force(U128) b);
}

operator + :: (a: U128, b: u64) -> U128 {
    return a + U128.{b, 0};
}

operator - :: (a: U128, b: U128) -> U128 {
    return a + U128.{~b.low, ~b.high} + cast(u64) 1;
}

operator - :: (a: S128, b: S128) -> S128 {
    return cast,force(S128) (cast,force(U128) a - cast,force(U128) b);
}

operator - :: (a: S128) -> S128 {
    return cast,force(S128) (U128.{} - cast,force(U128) a);
}

multiply_64bits_with_overflow :: (a: u64, b: u64) -> (high: u64, low: u64) {
    mask: u64 = 0xffff_ffff;
    bottom := (a & mask) * (b & mask);
    middle := (a >> 32) * (b & mask) + (bottom >> 32);
    upper := middle >> 32;
    middle = (middle & mask) + (a & mask) * (b >> 32);
    return (a >> 32) * (b >> 32) + upper + (middle >> 32),
           (middle << 32) | (bottom & mask);
}

operator * :: (a: U128, b: U128) -> U128 {
    high, low := multiply_64bits_with_overflow(a.low, b.low);
    _, cross_a := multiply_64bits_with_overflow(a.high, b.low);
    _, cross_b := multiply_64bits_with_overflow(a.low, b.high);
    high, _ = int128_add_word(high, cross_a);
    high, _ = int128_add_word(high, cross_b);
    return .{low, high};
}

operator * :: (a: S128, b: S128) -> S128 {
    return cast,force(S128) (cast,force(U128) a * cast,force(U128) b);
}

operator * :: (a: S128, factor: s64) -> S128 #symmetric {
    return a * to_s128(factor);
}

operator * :: (a: U128, b: u64) -> U128 {
    return a * U128.{b, 0};
}

operator * :: (a: U128, b: s64) -> U128 {
    // Negative s64 factors retain the checked cast's range failure.
    return a * cast(u64) b;
}

operator < :: (a: U128, b: U128) -> bool {
    if a.high != b.high return a.high < b.high;
    return a.low < b.low;
}

operator < :: (a: S128, b: S128) -> bool {
    if a.high != b.high return a.high < b.high;
    return a.low < b.low;
}

operator <= :: (a: U128, b: U128) -> bool {
    return !(b < a);
}

operator <= :: (a: S128, b: S128) -> bool {
    return !(b < a);
}

operator > :: (a: U128, b: U128) -> bool {
    return b < a;
}

operator > :: (a: S128, b: S128) -> bool {
    return b < a;
}

operator >= :: (a: U128, b: U128) -> bool {
    return !(a < b);
}

operator >= :: (a: S128, b: S128) -> bool {
    return !(a < b);
}

operator << :: (a: U128, $$x: u8) -> U128 {
    // Shifts of 128 or more discard every bit.
    if x >= 128 return .{};
    if x == 0 return a;
    if x >= 64 return .{0, a.low << (x - 64)};
    return .{a.low << x, (a.high << x) | (a.low >> (64 - x))};
}

operator << :: (a: S128, $$x: u8) -> S128 {
    // Signed left shift preserves the two's-complement bit pattern;
    // counts of 128 or more produce zero through the unsigned implementation.
    return cast,force(S128) (cast,force(U128) a << x);
}

operator >> :: (a: U128, $$x: u8) -> U128 {
    // Logical shifts of 128 or more discard every bit.
    if x >= 128 return .{};
    if x == 0 return a;
    if x >= 64 return .{a.high >> (x - 64), 0};
    return .{(a.low >> x) | (a.high << (64 - x)), a.high >> x};
}

operator >> :: (a: S128, $$x: u8) -> S128 {
    // Arithmetic overshifts retain only the sign bit.
    if x >= 128 return .{cast,no_check(u64) (a.high >> 63), a.high >> 63};
    if x == 0 return a;
    if x >= 64 return .{cast,no_check(u64) (a.high >> (x - 64)), a.high >> 63};
    return .{(a.low >> x) | (cast,no_check(u64) a.high << (64 - x)), a.high >> x};
}

logical_shift_right :: (a: S128, $$x: u8) -> S128 {
    return cast,force(S128) (cast,force(U128) a >> x);
}

unsigned_divide_with_remainder :: (u: U128, v: U128) ->
    quotient: U128, remainder: U128, overflow_or_divide_by_zero: bool {
    if !v return U128_ERROR, U128_ERROR, true;

    quotient: U128;
    remainder: U128;
    // An MSB-first scan keeps the pre-shift remainder below 2^127: either
    // remainder < v < 2^127, or each proper dividend prefix is < v. Thus the
    // shifted remainder fits U128.
    for < bit: 0..127 {
        remainder = remainder << cast(u8) 1;
        if bit >= 64 remainder.low |= (u.high >> (bit - 64)) & 1;
        else remainder.low |= (u.low >> bit) & 1;
        if remainder >= v {
            remainder -= v;
            if bit >= 64 quotient.high |= cast(u64) 1 << (bit - 64);
            else quotient.low |= cast(u64) 1 << bit;
        }
    }
    return quotient, remainder, false;
}

signed_divide_with_remainder :: (dividend: S128, divisor: S128) ->
    quotient: S128, remainder: S128, overflow_or_divide_by_zero: bool {
    if !divisor return S128_ERROR, S128_ERROR, true;
    // The minimum signed value divided by -1 reports overflow.
    if dividend.high == S64_MIN && dividend.low == 0 &&
       divisor.high == -1 && divisor.low == U64_MAX
        return S128_ERROR, S128_ERROR, true;

    u := ifx dividend.high < 0 then -dividend else dividend;
    v := ifx divisor.high < 0 then -divisor else divisor;
    uq, ur, error := unsigned_divide_with_remainder(cast,force(U128) u, cast,force(U128) v);
    q := cast,force(S128) uq;
    r := cast,force(S128) ur;
    if (dividend.high < 0) != (divisor.high < 0) q = -q;
    // Remainder is the nonnegative magnitude, independent of signs.
    return q, r, error;
}

operator / :: (dividend: U128, divisor: U128) -> U128 {
    assert(!!divisor, "Cannot divide by zero!");
    quotient, _, _ := unsigned_divide_with_remainder(dividend, divisor);
    return quotient;
}

operator / :: (dividend: S128, divisor: S128) -> S128 {
    assert(!!divisor, "Cannot divide by zero!");
    quotient, _, _ := signed_divide_with_remainder(dividend, divisor);
    return quotient;
}

operator / :: (a: S128, factor: s64) -> S128 {
    return a / to_s128(factor);
}

#scope_file

int128_add_word :: (a: u64, b: u64) -> (value: u64, carry: u64) {
    mask: u64 = 0xffff_ffff;
    low := (a & mask) + (b & mask);
    high := (a >> 32) + (b >> 32) + (low >> 32);
    return (high << 32) | (low & mask), high >> 32;
}

#scope_module;
struct_hash_mode :: (key: *$K)         -> Table_Hash_Mode { return .SINGLE_CHAIN; }
struct_hash_mode :: (key: *S128)       -> Table_Hash_Mode { return .BYTES; }
struct_hash_mode :: (key: *U128)       -> Table_Hash_Mode { return .BYTES; }
struct_hash_mode :: (key: *Apollo_Time) -> Table_Hash_Mode { return .BYTES; }

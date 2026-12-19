// Shared by Basic and Jai_Lexer: allocate no storage outside the call and
// round a significand exactly once, independently of the caller’s grammar.
#scope_module;

// Every binary64 rounding boundary is an odd integer of at most 54 bits
// times a power of two >= 2^-1075. Its terminating decimal has fewer than
// 800 significant digits (54*log10(2) + 1075*log10(5) < 769). Beyond 800,
// only a nonzero sticky bit can affect rounding at an exact midpoint.
FLOAT_DIGITS :: 800;
Float_Integer :: struct {
    words: [86]u32; // 800 decimal digits plus headroom for normalization
    used: int;
}

float_mul_add :: (a: *Float_Integer, factor: u32, add: u32) {
    carry := cast(u64) add;
    for i: 0..a.used-1 {
        carry += cast(u64) a.words[i] * factor;
        a.words[i] = cast,trunc(u32) carry;
        carry >>= 32;
    }
    if carry != 0 { a.words[a.used] = cast(u32) carry; a.used += 1; }
}

float_bit_count :: (a: *Float_Integer) -> int {
    top := a.words[a.used-1];
    n := (a.used-1) * 32;
    while top != 0 { n += 1; top >>= 1; }
    return n;
}

float_shift :: (a: *Float_Integer, shift: int) {
    if a.used == 0 return;
    whole := shift / 32;
    bits := shift % 32;
    if bits > 0 float_mul_add(a, cast(u32) 1 << bits, 0);
    if whole > 0 {
        i := a.used;
        while i > 0 { i -= 1; a.words[i+whole] = a.words[i]; }
        for i: 0..whole-1 a.words[i] = 0;
        a.used += whole;
    }
}

float_cmp :: (a: *Float_Integer, b: *Float_Integer) -> int {
    if a.used != b.used return a.used-b.used;
    i := a.used;
    while i > 0 {
        i -= 1;
        if a.words[i] != b.words[i] return ifx a.words[i] > b.words[i] then 1 else -1;
    }
    return 0;
}

// Called only for a >= b. The high extra bit supplies the borrow without
// depending on wrapping subtraction or a particular target's carry flags.
float_sub :: (a: *Float_Integer, b: *Float_Integer) {
    borrow: u64;
    for i: 0..a.used-1 {
        word := 0x100000000 + cast(u64) a.words[i] - borrow;
        if i < b.used word -= b.words[i];
        a.words[i] = cast,trunc(u32) word;
        borrow = 1 - (word >> 32);
    }
    while a.used > 0 && a.words[a.used-1] == 0 a.used -= 1;
}

// Convert N * 10^scale (or N * 2^scale for hex). N is nonzero and the
// decimal caller has already restricted the order to the binary64 range.
float_from_digits :: (num: *Float_Integer, scale: int, sticky: bool, $fraction: int, $bias: int, $decimal := true) -> u64, bool {
    den: Float_Integer;
    float_mul_add(*den, 1, 1);
    // Move the powers of two to the binary exponent; keep only powers of five
    // in the ratio. Small batches avoid a limb scan for each decimal place.
    #if decimal {
        power := scale;
        side := num;
        if power < 0 { power = -power; side = *den; }
        while power >= 13 { float_mul_add(side, 1220703125, 0); power -= 13; }
        for 1..power float_mul_add(side, 5, 0);
    }

    shift := float_bit_count(num) - float_bit_count(*den);
    if shift >= 0 float_shift(*den, shift); else float_shift(num, -shift);
    e := scale + shift;
    if float_cmp(num, *den) < 0 { float_shift(num, 1); e -= 1; }
    if e > bias return 0, false;
    if e < -bias-fraction return 0, true;
    // num/den is in [1,2). Emit exactly the bits at or above the ULP,
    // then compare the remaining exact rational with half an ULP.
    count := ifx fraction+1 < e+bias+fraction then fraction+1 else e+bias+fraction;
    bits: u64;
    for 1..count {
        bits <<= 1;
        if float_cmp(num, *den) >= 0 { bits |= 1; float_sub(num, *den); }
        float_shift(num, 1);
    }
    half := float_cmp(num, *den);
    if half > 0 || (half == 0 && (sticky || (bits & 1) != 0)) bits += 1;
    if e >= 1-bias bits += cast(u64) (e + bias-1) << fraction;
    if bits >= (cast(u64)(2*bias+1) << fraction) return 0, false;
    return bits, true;
}

// Requires small <= 2^53 and |scale| <= 22: both operands are exact.
float_short_decimal :: (small: u64, scale: int) -> float64 {
    powers :: float64.[1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
                       1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22];
    factor := powers[ifx scale < 0 then -scale else scale];
    result := cast(float64) small;
    if scale < 0 result /= factor; else result *= factor;
    return result;
}

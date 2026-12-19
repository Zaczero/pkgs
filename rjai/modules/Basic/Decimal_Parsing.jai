#load "Float_Conversion.jai";
// Counted decimal prefix -> IEEE round-to-nearest, ties-to-even. No locale,
// libm, heap, or intermediate floating-point rounding in either width.
#scope_export;
string_to_float :: (value: string) -> float32, bool, string {
    bits, ok, suffix := decimal_bits(value, 23, 127);
    word := cast(u32)bits;
    return (cast(*float32)*word).*, ok, suffix;
}
string_to_float64 :: (value: string) -> float64, bool, string {
    bits, ok, suffix := decimal_bits(value, 52, 1023);
    return (cast(*float64)*bits).*, ok, suffix;
}

#scope_module;
// Like string_to_float64, but consume overflowing decimals as signed infinity.
string_to_float64_ieee :: (value: string) -> float64, bool, string {
    bits, ok, suffix := decimal_bits(value, 52, 1023, allow_infinity = true);
    return (cast(*float64)*bits).*, ok, suffix;
}

#scope_file

decimal_bits :: (s: string, $fraction: int, $bias: int, allow_infinity := false) -> u64, bool, string #no_aoc {
    value := s;
    if !value.data return 0, false, s;
    while value.count > 0 && is_space(value.data[0]) { value.data += 1; value.count -= 1; }
    if value.count <= 0 return 0, false, s;
    negative := value[0] == 45;
    index := ifx negative || value[0] == 43 then 1 else 0;
    start := index;
    small: u64;
    // Wrapping accumulation avoids a digit-count branch on short inputs. The
    // accumulator is used only if <=15 digits were read, when it is exact.
    while index < value.count && is_digit(value[index]) {
        small = small*10 + cast(u64)(value[index]-48);
        index += 1;
    }
    point := index-start;
    digits := point;
    if index < value.count && value[index] == 46 {
        index += 1;
        fraction_start := index;
        while index < value.count && is_digit(value[index]) {
            small = small*10 + cast(u64)(value[index]-48);
            index += 1;
        }
        digits += index-fraction_start;
    }
    if digits == 0 return 0, false, s;
    first_byte := start;
    first := 0;
    last := digits-1;
    nonzero := small != 0;
    if digits > 15 || (nonzero && (value[start] == 48 || value[start] == 46)) {
        // Decimal order excludes leading zeroes, even if a large exponent
        // later cancels them. Keep only significant digits on the exact path.
        first = -1;
        ordinal := 0;
        for byte: start..index-1 {
            if value[byte] == 46 continue;
            if value[byte] != 48 {
                if first < 0 { first = ordinal; first_byte = byte; }
                last = ordinal;
            }
            ordinal += 1;
        }
        nonzero = first >= 0;
        if !nonzero first = 0;
    }
    dp := point-first;
    if index < value.count && (value[index] == 69 || value[index] == 101) {
        probe := index + 1;
        minus := probe < value.count && value[probe] == 45;
        if minus || (probe < value.count && value[probe] == 43) probe += 1;
        begin := probe;
        exp: u64;
        cap := cast(u64) value.count + 1000;
        while probe < value.count && value[probe] >= 48 && value[probe] <= 57 {
            // Even the longest mantissa in this input can't cancel a larger exponent.
            if exp > cap/10 exp = cap;
            else exp = min(cap, exp*10 + cast(u64) (value[probe]-48));
            probe += 1;
        }
        if probe > begin {
            index = probe;
            // Orient the addition so exp is positive. Cancel before clamping:
            // e.g. a 310-digit integer followed by e-309 can still denote 1.
            if minus dp = -dp;
            if dp >= 0 dp = min(1000, dp) + cast(int) min(exp, cast(u64) 1000);
            else {
                magnitude := cast(u64) (-dp);
                if exp >= magnitude dp = cast(int) min(exp-magnitude, cast(u64) 1000);
                else dp = -cast(int) min(magnitude-exp, cast(u64) 1000);
            }
            if minus dp = -dp;
        }
    }
    bits: u64;
    if nonzero && dp >= -323 {
        finite := dp <= 309;
        scale: int = dp - (digits - first);
        if digits <= 15 && scale >= -22 && scale <= 22 && fraction == 52 {
            result := float_short_decimal(small, scale);
            bits = (cast(*u64)*result).*;
        } else if finite {
            num: Float_Integer;
            n := min(FLOAT_DIGITS, last-first+1);
            byte := first_byte;
            for 1..n {
                if value[byte] == 46 byte += 1;
                float_mul_add(*num, 10, cast(u32) (value[byte]-48));
                byte += 1;
            }
            bits, finite = float_from_digits(*num, dp-n, last-first >= n, fraction, bias);
        }
        if !finite {
            if !allow_infinity return 0, false, s;
            bits = cast(u64)(2*bias+1) << fraction;
        }
    }
    if negative bits |= ifx fraction == 52 then 0x8000000000000000 else 0x80000000;
    return bits, true, .{value.count-index, value.data+index};
}

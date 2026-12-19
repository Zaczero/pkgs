#scope_module;

Numeric_Float_Class :: enum {
    ZERO;
    SUBNORMAL;
    NORMAL;
    INFINITY;
    NAN;
}

NUMERIC_SIGN32 :: cast(u32) 0x80000000;
NUMERIC_EXP32 :: cast(u32) 0x7f800000;
NUMERIC_FRAC32 :: cast(u32) 0x007fffff;
NUMERIC_SIGN64 :: cast(u64) 0x8000000000000000;
NUMERIC_EXP64 :: cast(u64) 0x7ff0000000000000;
NUMERIC_FRAC64 :: cast(u64) 0x000fffffffffffff;
NUMERIC_QNAN32 :: cast(float32) 0h7fc00000;
NUMERIC_QNAN64 :: cast(float64) 0h7ff80000_00000000;

#scope_file;
numeric_leading_zeros :: (value: u64, zero_is_poison: bool) -> u64 #intrinsic "llvm.ctlz.i64";

// Ordinary Jai unions provide equal-width IEEE bit transport.
Numeric_Float_Bits32 :: union {
    value: float32;
    bits: u32;
}

Numeric_Float_Bits64 :: union {
    value: float64;
    bits: u64;
}

#scope_module;

numeric_bits32 :: (x: float32) -> u32 {
    view: Numeric_Float_Bits32 = ---;
    view.value = x;
    return view.bits;
}

numeric_bits64 :: (x: float64) -> u64 {
    view: Numeric_Float_Bits64 = ---;
    view.value = x;
    return view.bits;
}

numeric_from_bits64 :: (bits: u64) -> float64 {
    view: Numeric_Float_Bits64 = ---;
    view.bits = bits;
    return view.value;
}

numeric_from_bits32 :: (bits: u32) -> float32 {
    view: Numeric_Float_Bits32 = ---;
    view.bits = bits;
    return view.value;
}

numeric_class32 :: (x: float32) -> Numeric_Float_Class {
    bits := numeric_bits32(x);
    exponent := bits & NUMERIC_EXP32;
    if exponent == NUMERIC_EXP32 {
        if bits & NUMERIC_FRAC32 return .NAN;
        return .INFINITY;
    }
    if exponent == 0 {
        if bits & NUMERIC_FRAC32 return .SUBNORMAL;
        return .ZERO;
    }
    return .NORMAL;
}

numeric_class64 :: (x: float64) -> Numeric_Float_Class {
    bits := numeric_bits64(x);
    exponent := bits & NUMERIC_EXP64;
    if exponent == NUMERIC_EXP64 {
        if bits & NUMERIC_FRAC64 return .NAN;
        return .INFINITY;
    }
    if exponent == 0 {
        if bits & NUMERIC_FRAC64 return .SUBNORMAL;
        return .ZERO;
    }
    return .NORMAL;
}

// The caller classifies x as finite and nonzero before decoding it.
numeric_decode64 :: (x: float64)
    -> (sign: u64, significand: u64, exponent: s32)
{
    bits := numeric_bits64(x);
    sign := bits & NUMERIC_SIGN64;
    significand: u64;
    exponent: s32;
    fraction := bits & NUMERIC_FRAC64;
    exponent_field := (bits & NUMERIC_EXP64) >> 52;

    if exponent_field == 0 {
        // A nonzero subnormal fraction has its top bit in 0..51.
        top_bit := 63 - cast(s32) numeric_leading_zeros(fraction, false);
        significand = fraction << (52 - top_bit);
        exponent = top_bit - 1074;
        return sign, significand, exponent;
    }

    significand = (NUMERIC_FRAC64 + 1) | fraction;
    exponent = cast(s32) exponent_field - 1023;
    return sign, significand, exponent;
}

// Zero and nonfinite inputs pass through with a zero exponent.
numeric_frexp64 :: (x: float64) -> (result: float64, pow2: s32) {
    class := numeric_class64(x);
    if class == .ZERO || class == .INFINITY || class == .NAN return x, 0;

    sign, significand, exponent := numeric_decode64(x);
    result_bits := sign | (cast(u64) 1022 << 52) | (significand & NUMERIC_FRAC64);
    return numeric_from_bits64(result_bits), exponent + 1;
}

// Subnormal scaling rounds once to nearest, ties to even.
numeric_ldexp64 :: (x: float64, pw2: s32) -> float64 {
    class := numeric_class64(x);
    if class == .ZERO || class == .INFINITY || class == .NAN return x;

    sign, significand, exponent := numeric_decode64(x);
    // Widen before adding so every s32 scale remains representable.
    high := cast(s64) exponent + cast(s64) pw2;
    if high > 1023 return numeric_from_bits64(sign | NUMERIC_EXP64);
    if high >= -1022 {
        exponent_field := cast(u64) (high + 1023);
        fraction := significand & NUMERIC_FRAC64;
        return numeric_from_bits64(sign | (exponent_field << 52) | fraction);
    }

    right_shift := -high - 1022;
    if right_shift >= 54 return numeric_from_bits64(sign);

    shift := cast(u32) right_shift;
    quotient := significand >> shift;
    remainder := significand & ((cast(u64) 1 << shift) - 1);
    halfway := cast(u64) 1 << (shift - 1);
    if remainder > halfway || (remainder == halfway && (quotient & 1) != 0) {
        quotient += 1;
    }
    if quotient >= NUMERIC_FRAC64 + 1 {
        return numeric_from_bits64(sign | (cast(u64) 1 << 52));
    }
    return numeric_from_bits64(sign | quotient);
}

// The VM and emitted target code both round directly to the operand width.
numeric_sqrt64 :: (x: float64) -> float64 #intrinsic "llvm.sqrt.f64";
numeric_sqrt32 :: (x: float32) -> float32 #intrinsic "llvm.sqrt.f32";

// Adjacent encodings enclose one RN result without changing the
// caller's floating-point mode.
numeric_next_up64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .NAN return x;

    bits := numeric_bits64(x);
    if class == .ZERO return numeric_from_bits64(1);
    if bits == NUMERIC_EXP64 return x;
    if bits & NUMERIC_SIGN64 return numeric_from_bits64(bits - 1);
    return numeric_from_bits64(bits + 1);
}

numeric_next_down64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .NAN return x;

    bits := numeric_bits64(x);
    if class == .ZERO return numeric_from_bits64(NUMERIC_SIGN64 | 1);
    if bits == (NUMERIC_SIGN64 | NUMERIC_EXP64) return x;
    if bits & NUMERIC_SIGN64 return numeric_from_bits64(bits + 1);
    return numeric_from_bits64(bits - 1);
}

// Max scaling keeps finite directions bounded and preserves signed
// zero for the zero-vector result.
numeric_unit64 :: (components: [$N]float64) -> [N]float64
#modify { return N == 2 || N == 3; }
{
    magnitude: float64 = 0.0;
    for i: 0..N-1 {
        class := numeric_class64(components[i]);
        if class == .NAN || class == .INFINITY {
            result: [N]float64 = ---;
            for j: 0..N-1 result[j] = NUMERIC_QNAN64;
            return result;
        }

        bits := numeric_bits64(components[i]) & (NUMERIC_EXP64 | NUMERIC_FRAC64);
        absolute := numeric_from_bits64(bits);
        if absolute > magnitude magnitude = absolute;
    }
    if magnitude == 0.0 return components;

    scaled: [N]float64 = ---;
    for i: 0..N-1 scaled[i] = components[i] / magnitude;
    squared: float64 = scaled[0] * scaled[0];
    for i: 1..N-1 squared += scaled[i] * scaled[i];

    length := numeric_sqrt64(squared);
    result: [N]float64 = ---;
    for i: 0..N-1 result[i] = scaled[i] / length;
    return result;
}

// One outward neighbor of a finite RN result encloses the exact
// operation; invalid domains return a quiet NaN without logging.
numeric_add_up64 :: (a: float64, b: float64) -> float64 {
    a_class := numeric_class64(a);
    b_class := numeric_class64(b);
    if a_class == .INFINITY || a_class == .NAN || b_class == .INFINITY || b_class == .NAN {
        return NUMERIC_QNAN64;
    }
    return numeric_next_up64(a + b);
}

numeric_add_down64 :: (a: float64, b: float64) -> float64 {
    a_class := numeric_class64(a);
    b_class := numeric_class64(b);
    if a_class == .INFINITY || a_class == .NAN || b_class == .INFINITY || b_class == .NAN {
        return NUMERIC_QNAN64;
    }
    return numeric_next_down64(a + b);
}

numeric_mul_up64 :: (a: float64, b: float64) -> float64 {
    a_class := numeric_class64(a);
    b_class := numeric_class64(b);
    if a_class == .INFINITY || a_class == .NAN || b_class == .INFINITY || b_class == .NAN {
        return NUMERIC_QNAN64;
    }
    return numeric_next_up64(a * b);
}

numeric_mul_down64 :: (a: float64, b: float64) -> float64 {
    a_class := numeric_class64(a);
    b_class := numeric_class64(b);
    if a_class == .INFINITY || a_class == .NAN || b_class == .INFINITY || b_class == .NAN {
        return NUMERIC_QNAN64;
    }
    return numeric_next_down64(a * b);
}

numeric_div_up64 :: (a: float64, b: float64) -> float64 {
    a_class := numeric_class64(a);
    b_class := numeric_class64(b);
    if a_class == .INFINITY || a_class == .NAN
        || b_class == .INFINITY || b_class == .NAN || b_class == .ZERO
    {
        return NUMERIC_QNAN64;
    }
    return numeric_next_up64(a / b);
}

numeric_div_down64 :: (a: float64, b: float64) -> float64 {
    a_class := numeric_class64(a);
    b_class := numeric_class64(b);
    if a_class == .INFINITY || a_class == .NAN
        || b_class == .INFINITY || b_class == .NAN || b_class == .ZERO
    {
        return NUMERIC_QNAN64;
    }
    return numeric_next_down64(a / b);
}

numeric_sqrt_up64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .ZERO return 0.0;
    if class == .NAN || class == .INFINITY || (numeric_bits64(x) & NUMERIC_SIGN64) {
        return NUMERIC_QNAN64;
    }
    return numeric_next_up64(numeric_sqrt64(x));
}

numeric_sqrt_down64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .ZERO return 0.0;
    if class == .NAN || class == .INFINITY || (numeric_bits64(x) & NUMERIC_SIGN64) {
        return NUMERIC_QNAN64;
    }

    result := numeric_next_down64(numeric_sqrt64(x));
    if result < 0.0 return 0.0;
    return result;
}

numeric_dot_bounds64 :: (a: [3]float64, b: [3]float64)
    -> (lower: float64, upper: float64)
{
    lower: float64 = 0.0;
    upper: float64 = 0.0;
    for i: 0..2 {
        a_class := numeric_class64(a[i]);
        b_class := numeric_class64(b[i]);
        if a_class == .INFINITY || a_class == .NAN
            || b_class == .INFINITY || b_class == .NAN
        {
            return NUMERIC_QNAN64, NUMERIC_QNAN64;
        }

        product_lower := numeric_mul_down64(a[i], b[i]);
        product_upper := numeric_mul_up64(a[i], b[i]);
        product_lower_class := numeric_class64(product_lower);
        product_upper_class := numeric_class64(product_upper);
        if product_lower_class == .INFINITY || product_lower_class == .NAN
            || product_upper_class == .INFINITY || product_upper_class == .NAN
        {
            return NUMERIC_QNAN64, NUMERIC_QNAN64;
        }

        lower = numeric_add_down64(lower, product_lower);
        upper = numeric_add_up64(upper, product_upper);
        lower_class := numeric_class64(lower);
        upper_class := numeric_class64(upper);
        if lower_class == .INFINITY || lower_class == .NAN
            || upper_class == .INFINITY || upper_class == .NAN
        {
            return NUMERIC_QNAN64, NUMERIC_QNAN64;
        }
    }
    return lower, upper;
}

// Directed ratios, squares, sums, roots, and rescaling enclose the
// norm; normalized nonzero inputs retain a positive lower bound.
numeric_norm_bounds64 :: (components: [$N]float64)
    -> (lower: float64, upper: float64)
#modify { return N == 6 || N == 9; }
{
    scale: float64 = 0.0;
    for i: 0..N-1 {
        class := numeric_class64(components[i]);
        if class == .INFINITY || class == .NAN {
            return NUMERIC_QNAN64, NUMERIC_QNAN64;
        }

        bits := numeric_bits64(components[i]) & (NUMERIC_EXP64 | NUMERIC_FRAC64);
        absolute := numeric_from_bits64(bits);
        if absolute > scale scale = absolute;
    }
    if scale == 0.0 return 0.0, 0.0;

    squared_lower: float64 = 0.0;
    squared_upper: float64 = 0.0;
    for i: 0..N-1 {
        ratio_lower := numeric_div_down64(components[i], scale);
        ratio_upper := numeric_div_up64(components[i], scale);
        lower_bits := numeric_bits64(ratio_lower) & (NUMERIC_EXP64 | NUMERIC_FRAC64);
        upper_bits := numeric_bits64(ratio_upper) & (NUMERIC_EXP64 | NUMERIC_FRAC64);
        lower_absolute := numeric_from_bits64(lower_bits);
        upper_absolute := numeric_from_bits64(upper_bits);

        absolute_lower: float64 = 0.0;
        if !(ratio_lower <= 0.0 && ratio_upper >= 0.0) {
            if lower_absolute < upper_absolute {
                absolute_lower = lower_absolute;
            } else {
                absolute_lower = upper_absolute;
            }
        }

        absolute_upper := lower_absolute;
        if upper_absolute > absolute_upper absolute_upper = upper_absolute;

        term_lower := numeric_mul_down64(absolute_lower, absolute_lower);
        if term_lower < 0.0 term_lower = 0.0;
        term_upper := numeric_mul_up64(absolute_upper, absolute_upper);
        squared_lower = numeric_add_down64(squared_lower, term_lower);
        if squared_lower < 0.0 squared_lower = 0.0;
        squared_upper = numeric_add_up64(squared_upper, term_upper);
    }

    root_lower := numeric_sqrt_down64(squared_lower);
    root_upper := numeric_sqrt_up64(squared_upper);
    lower := numeric_mul_down64(scale, root_lower);
    if lower < 0.0 lower = 0.0;
    upper := numeric_mul_up64(scale, root_upper);
    return lower, upper;
}

// Widening before products and differences preserves finite f32
// component ranges through a fixed-size f64 sum.
numeric_length32 :: (components: [$N]float32) -> float64
#modify { return N == 2 || N == 3 || N == 4; }
{
    squared: float64 = 0.0;
    for component: components {
        widened := cast(float64) component;
        squared += widened * widened;
    }
    return numeric_sqrt64(squared);
}

numeric_distance32 :: (a: [$N]float32, b: [N]float32) -> float64
#modify { return N == 2 || N == 3 || N == 4; }
{
    squared: float64 = 0.0;
    for i: 0..N-1 {
        difference: float64 = cast(float64) a[i] - cast(float64) b[i];
        squared += difference * difference;
    }
    return numeric_sqrt64(squared);
}

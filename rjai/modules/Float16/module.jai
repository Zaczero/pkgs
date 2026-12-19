#scope_export;

// Float16 is a distinct 16-bit storage type; conversion routines
// expose its IEEE-754 binary16 encoding as u16 for packed data and shader APIs.
Float16 :: #type,distinct u16;

float32_to_float16 :: (value: float32) -> u16 {
    value_bits := (cast(*u32) *value).*;
    sign := (value_bits >> 16) & 0x8000;
    exponent := (value_bits >> 23) & 0xff;
    fraction := value_bits & 0x7fffff;

    if exponent == 0xff {
        if fraction == 0 return cast(u16) (sign | 0x7c00);
        // Preserve the high payload bits and force a quiet NaN.
        payload := (fraction >> 13) | 0x0200;
        return cast(u16) (sign | 0x7c00 | payload);
    }

    if exponent == 0 return cast(u16) sign;
    unbiased_exponent := cast(s32) exponent - 127;
    if unbiased_exponent > 15 return cast(u16) (sign | 0x7c00);

    significand := 0x800000 | fraction;
    if unbiased_exponent >= -14 {
        half_exponent := cast(u32) (unbiased_exponent + 15);
        rounded_fraction := significand >> 13;
        remainder := significand & 0x1fff;
        if remainder > 0x1000 || (remainder == 0x1000 && (rounded_fraction & 1) != 0) {
            rounded_fraction += 1;
        }
        if rounded_fraction == 0x800 {
            rounded_fraction = 0;
            half_exponent += 1;
        }
        if half_exponent >= 31 return cast(u16) (sign | 0x7c00);
        return cast(u16) (sign | (half_exponent << 10) | (rounded_fraction & 0x3ff));
    }

    if unbiased_exponent < -25 return cast(u16) sign;
    shift := cast(u32) (-unbiased_exponent - 1);
    rounded := significand >> shift;
    mask := (cast(u32) 1 << shift) - 1;
    remainder := significand & mask;
    halfway := cast(u32) 1 << (shift - 1);
    if remainder > halfway || (remainder == halfway && (rounded & 1) != 0) {
        rounded += 1;
    }
    return cast(u16) (sign | rounded);
}

// Lift by bits so NaN payloads, including the signaling bit, survive unchanged.
float16_to_float32 :: (bits: u16) -> float32 {
    sign := (cast(u32) bits & 0x8000) << 16;
    exponent := (cast(u32) bits >> 10) & 0x1f;
    fraction := cast(u32) bits & 0x03ff;
    result_bits: u32;

    if exponent == 0 {
        if fraction == 0 {
            result_bits = sign;
        } else {
            normalized_exponent: s32 = -14;
            while (fraction & 0x400) == 0 {
                fraction <<= 1;
                normalized_exponent -= 1;
            }
            fraction &= 0x3ff;
            result_bits = sign | (cast(u32) (normalized_exponent + 127) << 23) | (fraction << 13);
        }
    } else if exponent == 0x1f {
        result_bits = sign | 0x7f800000 | (fraction << 13);
    } else {
        result_bits = sign | ((exponent + 112) << 23) | (fraction << 13);
    }

    return (cast(*float32) *result_bits).*;
}

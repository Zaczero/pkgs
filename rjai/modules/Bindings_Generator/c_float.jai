// Exact binary32/binary64 operations used while preparing C constant recipes.
#scope_module

C_Float_Category :: enum u8 {
    ZERO;
    FINITE;
    INFINITY;
    NAN;
}

C_Float_Decoded :: struct {
    category: C_Float_Category;
    sign: bool;
    signaling: bool;
    significand: u64;
    exponent: s32;
    payload: u64;
}

C_Float_Big :: struct {
    words: [66] u32;
}

C_Float_Flags :: enum_flags u8 {
    INVALID;
    DIV_BY_ZERO;
    INEXACT;
    OVERFLOW;
    UNDERFLOW;
}

C_Float_Result :: struct {
    bits: u64;
    flags: C_Float_Flags;
}

C_Float_Rounding :: struct {
    quotient: u64;
    inexact: bool;
}

c_float_fraction_bits :: (width: u8) -> s32 {
    return ifx width == 32 then 23 else 52;
}

c_float_precision :: (width: u8) -> s32 {
    return c_float_fraction_bits(width) + 1;
}

c_float_min_exponent :: (width: u8) -> s32 {
    return ifx width == 32 then -126 else -1022;
}

c_float_max_exponent :: (width: u8) -> s32 {
    return ifx width == 32 then 127 else 1023;
}

c_float_bias :: (width: u8) -> s32 {
    return ifx width == 32 then 127 else 1023;
}

c_float_exponent_bits :: (width: u8) -> s32 {
    return ifx width == 32 then 8 else 11;
}

c_float_sign_mask :: (width: u8) -> u64 {
    return ifx width == 32 then cast(u64) 0x80000000 else 0x8000000000000000;
}

c_float_fraction_mask :: (width: u8) -> u64 {
    return ifx width == 32 then cast(u64) 0x007fffff else 0x000fffffffffffff;
}

c_float_exponent_mask :: (width: u8) -> u64 {
    return ifx width == 32 then cast(u64) 0x7f800000 else 0x7ff0000000000000;
}

c_float_quiet_nan_bit :: (width: u8) -> u64 {
    return ifx width == 32 then cast(u64) 0x00400000 else 0x0008000000000000;
}

c_float_all_bits_mask :: (width: u8) -> u64 {
    return ifx width == 32 then cast(u64) 0xffffffff else U64_MAX;
}

c_float_signed_bits :: (width: u8, sign: bool) -> u64 {
    return ifx sign then c_float_sign_mask(width) else 0;
}

c_float_decode :: (width: u8, bits: u64) -> C_Float_Decoded {
    result: C_Float_Decoded;
    sign_mask := c_float_sign_mask(width);
    fraction_mask := c_float_fraction_mask(width);
    exponent_mask := c_float_exponent_mask(width);
    fraction_bits := c_float_fraction_bits(width);
    exponent_field := (bits & exponent_mask) >> fraction_bits;
    fraction := bits & fraction_mask;
    result.sign = (bits & sign_mask) != 0;
    maximum_exponent_field := (cast(u64) 1 << c_float_exponent_bits(width)) - 1;
    if exponent_field == maximum_exponent_field {
        if fraction == 0 {
            result.category = .INFINITY;
        } else {
            result.category = .NAN;
            result.signaling = (fraction & c_float_quiet_nan_bit(width)) == 0;
            result.payload = fraction;
        }
        return result;
    }
    if exponent_field == 0 {
        if fraction == 0 {
            result.category = .ZERO;
        } else {
            result.category = .FINITE;
            result.significand = fraction;
            result.exponent = c_float_min_exponent(width) - fraction_bits;
        }
        return result;
    }
    result.category = .FINITE;
    result.significand = (cast(u64) 1 << fraction_bits) | fraction;
    result.exponent = cast(s32) exponent_field - c_float_bias(width) - fraction_bits;
    return result;
}

c_float_big_zero :: (value: *C_Float_Big) {
    for * value.words it.* = 0;
}

c_float_big_from_u64_shifted :: (value: *C_Float_Big, source: u64, shift: s32) -> bool {
    c_float_big_zero(value);
    if shift < 0 return false;
    if source == 0 return true;
    first := shift / 32;
    bit_offset := shift % 32;
    if first >= value.words.count return false;
    low := cast(u32) (source & 0xffffffff);
    high := cast(u32) (source >> 32);
    low_shifted := cast(u64) low << bit_offset;
    value.words[first] = cast,trunc(u32) low_shifted;
    if first + 1 < value.words.count {
        value.words[first + 1] = cast(u32) (low_shifted >> 32);
    } else if (low_shifted >> 32) != 0 return false;
    if high != 0 {
        if first + 1 >= value.words.count return false;
        high_shifted := cast(u64) high << bit_offset;
        value.words[first + 1] |= cast,trunc(u32) high_shifted;
        if first + 2 < value.words.count {
            value.words[first + 2] = cast(u32) (high_shifted >> 32);
        } else if (high_shifted >> 32) != 0 return false;
    }
    return true;
}

c_float_big_bit :: (value: *C_Float_Big, index: s32) -> bool {
    if index < 0 || index >= value.words.count * 32 return false;
    word := index / 32;
    offset := index % 32;
    return (value.words[word] & (cast(u32) 1 << offset)) != 0;
}

c_float_big_set_bit :: (value: *C_Float_Big, index: s32) -> bool {
    if index < 0 || index >= value.words.count * 32 return false;
    word := index / 32;
    offset := index % 32;
    value.words[word] |= cast(u32) 1 << offset;
    return true;
}

c_float_big_bit_length :: (value: *C_Float_Big) -> s32 {
    word_index := value.words.count - 1;
    while word_index >= 0 {
        word := value.words[word_index];
        if word {
            bits: s32;
            while word {
                bits += 1;
                word >>= 1;
            }
            return cast(s32) word_index * 32 + bits;
        }
        word_index -= 1;
    }
    return 0;
}

c_float_big_any_below :: (value: *C_Float_Big, bit_count: s32) -> bool {
    if bit_count <= 0 return false;
    whole_words := bit_count / 32;
    remaining_bits := bit_count % 32;
    for index: 0..whole_words - 1 if value.words[index] return true;
    if remaining_bits {
        mask := (cast(u32) 1 << remaining_bits) - 1;
        if value.words[whole_words] & mask return true;
    }
    return false;
}

c_float_big_shifted_u64 :: (value: *C_Float_Big, shift: s32) -> u64 {
    if shift < 0 return 0;
    result: u64;
    for bit_index: 0..63 {
        if c_float_big_bit(value, shift + cast(s32) bit_index) {
            result |= cast(u64) 1 << bit_index;
        }
    }
    return result;
}

c_float_big_compare :: (left: *C_Float_Big, right: *C_Float_Big) -> s32 {
    index := left.words.count - 1;
    while index >= 0 {
        if left.words[index] > right.words[index] return 1;
        if left.words[index] < right.words[index] return -1;
        index -= 1;
    }
    return 0;
}

c_float_big_add :: (left: *C_Float_Big, right: *C_Float_Big, result: *C_Float_Big) -> bool {
    carry: u64;
    for index: 0..result.words.count - 1 {
        sum := cast(u64) left.words[index] + right.words[index] + carry;
        result.words[index] = cast,trunc(u32) sum;
        carry = sum >> 32;
    }
    return carry == 0;
}

c_float_big_subtract :: (left: *C_Float_Big, right: *C_Float_Big, result: *C_Float_Big) -> bool {
    borrow: u64;
    for index: 0..result.words.count - 1 {
        minuend := cast(u64) left.words[index];
        subtrahend := cast(u64) right.words[index] + borrow;
        if minuend < subtrahend {
            result.words[index] = cast(u32) ((cast(u64) 1 << 32) + minuend - subtrahend);
            borrow = 1;
        } else {
            result.words[index] = cast(u32) (minuend - subtrahend);
            borrow = 0;
        }
    }
    return borrow == 0;
}

c_float_big_multiply_u64 :: (left: u64, right: u64, result: *C_Float_Big) {
    c_float_big_zero(result);
    left_words: [2] u32;
    right_words: [2] u32;
    left_words[0] = cast,trunc(u32) left;
    left_words[1] = cast(u32) (left >> 32);
    right_words[0] = cast,trunc(u32) right;
    right_words[1] = cast(u32) (right >> 32);
    for i: 0..1 {
        carry: u64;
        for j: 0..1 {
            position := i + j;
            product := cast(u64) left_words[i] * right_words[j]
                + result.words[position] + carry;
            result.words[position] = cast,trunc(u32) product;
            carry = product >> 32;
        }
        position := i + 2;
        while carry && position < result.words.count {
            sum := cast(u64) result.words[position] + carry;
            result.words[position] = cast,trunc(u32) sum;
            carry = sum >> 32;
            position += 1;
        }
    }
}

c_float_big_divide_u64 :: (
    numerator: *C_Float_Big,
    divisor: u64,
    quotient: *u64,
    remainder: *u64,
) -> bool {
    if divisor == 0 return false;
    quotient.* = 0;
    remainder.* = 0;
    bit_index := c_float_big_bit_length(numerator) - 1;
    while bit_index >= 0 {
        remainder.* = (remainder.* << 1) | cast(u64) c_float_big_bit(numerator, bit_index);
        if remainder.* >= divisor {
            remainder.* -= divisor;
            if bit_index >= 64 return false;
            quotient.* |= cast(u64) 1 << bit_index;
        }
        bit_index -= 1;
    }
    return true;
}

c_float_round_shift :: (
    value: *C_Float_Big,
    shift: s32,
    sticky: bool,
) -> C_Float_Rounding {
    result: C_Float_Rounding;
    if shift <= 0 {
        amount := -shift;
        if amount >= 64 return result;
        result.quotient = c_float_big_shifted_u64(value, 0) << amount;
        result.inexact = sticky;
        return result;
    }
    result.quotient = c_float_big_shifted_u64(value, shift);
    guard := c_float_big_bit(value, shift - 1);
    lower := c_float_big_any_below(value, shift - 1) || sticky;
    result.inexact = guard || lower;
    if guard && (lower || (result.quotient & 1) != 0) {
        result.quotient += 1;
    }
    return result;
}

c_float_infinity_bits :: (width: u8, sign: bool) -> u64 {
    return c_float_signed_bits(width, sign) | c_float_exponent_mask(width);
}

c_float_zero_bits :: (width: u8, sign: bool) -> u64 {
    return c_float_signed_bits(width, sign);
}

c_float_default_nan_bits :: (width: u8) -> u64 {
    return c_float_exponent_mask(width) | c_float_quiet_nan_bit(width);
}

c_float_quiet_nan_bits :: (width: u8, bits: u64) -> u64 {
    payload := (bits & c_float_fraction_mask(width)) | c_float_quiet_nan_bit(width);
    if (payload & c_float_fraction_mask(width)) == 0 payload = c_float_quiet_nan_bit(width);
    return (bits & c_float_sign_mask(width)) | c_float_exponent_mask(width) | payload;
}

c_float_round_pack :: (
    width: u8,
    sign: bool,
    significand: *C_Float_Big,
    exponent: s32,
    sticky := false,
) -> C_Float_Result {
    result: C_Float_Result;
    fraction_bits := c_float_fraction_bits(width);
    precision := fraction_bits + 1;
    minimum_exponent := c_float_min_exponent(width);
    maximum_exponent := c_float_max_exponent(width);
    quantum := minimum_exponent - fraction_bits;
    bit_length := c_float_big_bit_length(significand);
    if bit_length == 0 {
        result.bits = c_float_zero_bits(width, sign);
        if sticky result.flags |= .INEXACT | .UNDERFLOW;
        return result;
    }
    top_exponent := bit_length - 1 + exponent;
    if top_exponent > maximum_exponent {
        result.bits = c_float_infinity_bits(width, sign);
        result.flags = .OVERFLOW | .INEXACT;
        return result;
    }
    if top_exponent >= minimum_exponent {
        rounded := c_float_round_shift(significand, bit_length - precision, sticky);
        if rounded.inexact result.flags |= .INEXACT;
        if rounded.quotient >= (cast(u64) 1 << precision) {
            rounded.quotient >>= 1;
            top_exponent += 1;
        }
        if top_exponent > maximum_exponent {
            result.bits = c_float_infinity_bits(width, sign);
            result.flags |= .OVERFLOW | .INEXACT;
            return result;
        }
        exponent_field := cast(u64) (top_exponent + c_float_bias(width));
        fraction := rounded.quotient & c_float_fraction_mask(width);
        result.bits = c_float_signed_bits(width, sign)
            | (exponent_field << fraction_bits)
            | fraction;
        return result;
    }
    rounded := c_float_round_shift(significand, quantum - exponent, sticky);
    if rounded.inexact result.flags |= .INEXACT;
    if rounded.quotient >= (cast(u64) 1 << fraction_bits) {
        result.bits = c_float_signed_bits(width, sign) | (cast(u64) 1 << fraction_bits);
    } else {
        result.bits = c_float_signed_bits(width, sign) | rounded.quotient;
    }
    if rounded.inexact && (result.bits & c_float_exponent_mask(width)) == 0 {
        result.flags |= .UNDERFLOW;
    }
    return result;
}

c_float_convert_format :: (source_width: u8, source_bits: u64, target_width: u8) -> C_Float_Result {
    result: C_Float_Result;
    source_bits &= c_float_all_bits_mask(source_width);
    if source_width == target_width {
        result.bits = source_bits;
        return result;
    }
    decoded := c_float_decode(source_width, source_bits);
    if decoded.category == .INFINITY {
        result.bits = c_float_infinity_bits(target_width, decoded.sign);
        return result;
    }
    if decoded.category == .NAN {
        source_fraction_bits := c_float_fraction_bits(source_width);
        target_fraction_bits := c_float_fraction_bits(target_width);
        payload := decoded.payload;
        if source_fraction_bits > target_fraction_bits {
            payload >>= source_fraction_bits - target_fraction_bits;
        } else {
            payload <<= target_fraction_bits - source_fraction_bits;
        }
        payload &= c_float_fraction_mask(target_width);
        payload |= c_float_quiet_nan_bit(target_width);
        result.bits = c_float_signed_bits(target_width, decoded.sign)
            | c_float_exponent_mask(target_width) | payload;
        return result;
    }
    if decoded.category == .ZERO {
        result.bits = c_float_zero_bits(target_width, decoded.sign);
        return result;
    }
    significand: C_Float_Big;
    c_float_big_from_u64_shifted(*significand, decoded.significand, 0);
    return c_float_round_pack(target_width, decoded.sign, *significand, decoded.exponent);
}

c_float_from_integer :: (width: u8, value: C_Integer_Value) -> C_Float_Result {
    value = c_integer_normalize(value);
    sign := false;
    magnitude := value.bits;
    if value.type.is_signed {
        signed := c_integer_signed_value(value);
        if signed < 0 {
            sign = true;
            magnitude = cast,no_check(u64) (-(signed + 1)) + 1;
        } else {
            magnitude = cast(u64) signed;
        }
    }
    significand: C_Float_Big;
    c_float_big_from_u64_shifted(*significand, magnitude, 0);
    return c_float_round_pack(width, sign, *significand, 0);
}

c_float_compare :: (width: u8, left_bits: u64, right_bits: u64) -> order: s32, unordered: bool {
    left := c_float_decode(width, left_bits);
    right := c_float_decode(width, right_bits);
    if left.category == .NAN || right.category == .NAN return 0, true;
    if left.category == .ZERO && right.category == .ZERO return 0, false;
    left_magnitude := left_bits & ~c_float_sign_mask(width);
    right_magnitude := right_bits & ~c_float_sign_mask(width);
    if left.sign != right.sign return ifx left.sign then -1 else 1, false;
    if left.sign {
        if left_magnitude > right_magnitude return -1, false;
        if left_magnitude < right_magnitude return 1, false;
    } else {
        if left_magnitude > right_magnitude return 1, false;
        if left_magnitude < right_magnitude return -1, false;
    }
    return 0, false;
}

c_float_is_zero :: (width: u8, bits: u64) -> bool {
    return (bits & ~c_float_sign_mask(width)) == 0;
}

c_float_truth :: (width: u8, bits: u64) -> bool {
    return !c_float_is_zero(width, bits);
}

c_float_negate :: (width: u8, bits: u64) -> u64 {
    return (bits ^ c_float_sign_mask(width)) & c_float_all_bits_mask(width);
}

c_float_apply_unary :: (width: u8, operation: string, bits: u64) -> C_Float_Result {
    result: C_Float_Result;
    bits &= c_float_all_bits_mask(width);
    if operation == "+" {
        result.bits = bits;
        return result;
    }
    if operation == "-" {
        result.bits = c_float_negate(width, bits);
        return result;
    }
    result.bits = bits;
    return result;
}

c_float_add :: (width: u8, left_bits: u64, right_bits: u64) -> C_Float_Result {
    result: C_Float_Result;
    left := c_float_decode(width, left_bits);
    right := c_float_decode(width, right_bits);
    if left.category == .NAN || right.category == .NAN {
        result.bits = c_float_quiet_nan_bits(width, ifx left.category == .NAN then left_bits else right_bits);
        if (left.category == .NAN && left.signaling)
            || (right.category == .NAN && right.signaling)
        {
            result.flags |= .INVALID;
        }
        return result;
    }
    if left.category == .INFINITY || right.category == .INFINITY {
        if left.category == .INFINITY && right.category == .INFINITY && left.sign != right.sign {
            result.bits = c_float_default_nan_bits(width);
            result.flags = .INVALID;
            return result;
        }
        result.bits = ifx left.category == .INFINITY
            then c_float_infinity_bits(width, left.sign)
            else c_float_infinity_bits(width, right.sign);
        return result;
    }
    quantum := c_float_min_exponent(width) - c_float_fraction_bits(width);
    left_integer: C_Float_Big;
    right_integer: C_Float_Big;
    combined: C_Float_Big;
    left_shift := ifx left.category == .ZERO then 0 else left.exponent - quantum;
    right_shift := ifx right.category == .ZERO then 0 else right.exponent - quantum;
    if !c_float_big_from_u64_shifted(*left_integer, left.significand, left_shift)
        || !c_float_big_from_u64_shifted(*right_integer, right.significand, right_shift)
    {
        result.bits = c_float_default_nan_bits(width);
        result.flags = .INVALID;
        return result;
    }
    left_zero := left.category == .ZERO;
    right_zero := right.category == .ZERO;
    if left_zero && right_zero {
        result.bits = c_float_zero_bits(width, left.sign && right.sign);
        return result;
    }
    if left_zero {
        result.bits = right_bits & c_float_all_bits_mask(width);
        return result;
    }
    if right_zero {
        result.bits = left_bits & c_float_all_bits_mask(width);
        return result;
    }
    sign: bool;
    if left.sign == right.sign {
        sign = left.sign;
        if !c_float_big_add(*left_integer, *right_integer, *combined) {
            result.bits = c_float_infinity_bits(width, sign);
            result.flags = .OVERFLOW | .INEXACT;
            return result;
        }
    } else {
        comparison := c_float_big_compare(*left_integer, *right_integer);
        if comparison == 0 {
            // Exact cancellation under nearest-even rounding produces positive zero.
            result.bits = c_float_zero_bits(width, false);
            return result;
        }
        if comparison > 0 {
            sign = left.sign;
            c_float_big_subtract(*left_integer, *right_integer, *combined);
        } else {
            sign = right.sign;
            c_float_big_subtract(*right_integer, *left_integer, *combined);
        }
    }
    return c_float_round_pack(width, sign, *combined, quantum);
}

c_float_subtract :: (width: u8, left_bits: u64, right_bits: u64) -> C_Float_Result {
    left := c_float_decode(width, left_bits);
    right := c_float_decode(width, right_bits);
    if left.category == .NAN {
        result: C_Float_Result;
        result.bits = c_float_quiet_nan_bits(width, left_bits);
        if left.signaling || (right.category == .NAN && right.signaling)
            result.flags = .INVALID;
        return result;
    }
    if right.category == .NAN {
        result: C_Float_Result;
        result.bits = c_float_quiet_nan_bits(width, right_bits);
        if right.signaling result.flags = .INVALID;
        return result;
    }
    return c_float_add(width, left_bits, c_float_negate(width, right_bits));
}

c_float_multiply :: (width: u8, left_bits: u64, right_bits: u64) -> C_Float_Result {
    result: C_Float_Result;
    left := c_float_decode(width, left_bits);
    right := c_float_decode(width, right_bits);
    sign := left.sign != right.sign;
    if left.category == .NAN || right.category == .NAN {
        result.bits = c_float_quiet_nan_bits(width, ifx left.category == .NAN then left_bits else right_bits);
        if (left.category == .NAN && left.signaling) || (right.category == .NAN && right.signaling)
            result.flags |= .INVALID;
        return result;
    }
    left_zero := left.category == .ZERO;
    right_zero := right.category == .ZERO;
    left_inf := left.category == .INFINITY;
    right_inf := right.category == .INFINITY;
    if (left_zero && right_inf) || (left_inf && right_zero) {
        result.bits = c_float_default_nan_bits(width);
        result.flags = .INVALID;
        return result;
    }
    if left_inf || right_inf {
        result.bits = c_float_infinity_bits(width, sign);
        return result;
    }
    if left_zero || right_zero {
        result.bits = c_float_zero_bits(width, sign);
        return result;
    }
    product: C_Float_Big;
    c_float_big_multiply_u64(left.significand, right.significand, *product);
    return c_float_round_pack(width, sign, *product, left.exponent + right.exponent);
}

c_float_divide :: (width: u8, left_bits: u64, right_bits: u64) -> C_Float_Result {
    result: C_Float_Result;
    left := c_float_decode(width, left_bits);
    right := c_float_decode(width, right_bits);
    sign := left.sign != right.sign;
    if left.category == .NAN || right.category == .NAN {
        result.bits = c_float_quiet_nan_bits(width, ifx left.category == .NAN then left_bits else right_bits);
        if (left.category == .NAN && left.signaling) || (right.category == .NAN && right.signaling)
            result.flags |= .INVALID;
        return result;
    }
    left_zero := left.category == .ZERO;
    right_zero := right.category == .ZERO;
    left_inf := left.category == .INFINITY;
    right_inf := right.category == .INFINITY;
    if (left_zero && right_zero) || (left_inf && right_inf) {
        result.bits = c_float_default_nan_bits(width);
        result.flags = .INVALID;
        return result;
    }
    if left_inf {
        result.bits = c_float_infinity_bits(width, sign);
        return result;
    }
    if right_inf {
        result.bits = c_float_zero_bits(width, sign);
        return result;
    }
    if right_zero {
        result.bits = c_float_infinity_bits(width, sign);
        result.flags = .DIV_BY_ZERO;
        return result;
    }
    if left_zero {
        result.bits = c_float_zero_bits(width, sign);
        return result;
    }
    precision := c_float_precision(width);
    ratio_exponent: s32 = ifx left.significand < right.significand then -1 else 0;
    exponent_difference := left.exponent - right.exponent;
    result_exponent := exponent_difference + ratio_exponent;
    quantum := c_float_min_exponent(width) - c_float_fraction_bits(width);
    if result_exponent < quantum - 1 {
        result.bits = c_float_zero_bits(width, sign);
        result.flags = .INEXACT | .UNDERFLOW;
        return result;
    }
    shift := ifx result_exponent >= c_float_min_exponent(width)
        then precision + 1 - ratio_exponent
        else exponent_difference - quantum + 3;
    if shift < 0 || shift >= 128 {
        result.bits = c_float_default_nan_bits(width);
        result.flags = .INVALID;
        return result;
    }
    numerator: C_Float_Big;
    if !c_float_big_from_u64_shifted(*numerator, left.significand, shift) {
        result.bits = c_float_default_nan_bits(width);
        result.flags = .INVALID;
        return result;
    }
    quotient: u64;
    remainder: u64;
    if !c_float_big_divide_u64(*numerator, right.significand, *quotient, *remainder) {
        result.bits = c_float_default_nan_bits(width);
        result.flags = .INVALID;
        return result;
    }
    quotient_big: C_Float_Big;
    c_float_big_from_u64_shifted(*quotient_big, quotient, 0);
    quotient_exponent := ifx result_exponent >= c_float_min_exponent(width)
        then exponent_difference - shift
        else quantum - 3;
    packed := c_float_round_pack(width, sign, *quotient_big, quotient_exponent, sticky = remainder != 0);
    if remainder != 0 packed.flags |= .INEXACT;
    return packed;
}

c_float_convert_to_integer :: (
    width: u8,
    bits: u64,
    target: C_Integer_Type,
) -> C_Integer_Result {
    if target.rank == .BOOL
        return .{status = .VALUE, value = .{target, cast(u64) c_float_truth(width, bits)}};
    decoded := c_float_decode(width, bits);
    if decoded.category == .NAN || decoded.category == .INFINITY
        return .{.INVALID, reason = "C floating-to-integer conversion is outside the finite range"};
    magnitude: u64;
    if decoded.category == .FINITE {
        bit_count: s32;
        value := decoded.significand;
        while value {
            bit_count += 1;
            value >>= 1;
        }
        if decoded.exponent >= 0 {
            if bit_count + decoded.exponent > 64
                return .{.INVALID, reason = "C floating-to-integer conversion is outside the target range"};
            magnitude = decoded.significand << decoded.exponent;
        } else {
            right_shift := -decoded.exponent;
            if right_shift < 64 magnitude = decoded.significand >> right_shift;
        }
    }
    width_mask := c_integer_mask(target.width);
    if target.is_signed {
        limit := ifx decoded.sign
            then cast(u64) 1 << (target.width - 1)
            else (cast(u64) 1 << (target.width - 1)) - 1;
        if magnitude > limit
            return .{.INVALID, reason = "C floating-to-signed-integer conversion is outside the target range"};
    } else if decoded.sign && magnitude != 0 {
        return .{.INVALID, reason = "C floating-to-unsigned-integer conversion is outside the target range"};
    } else if magnitude > width_mask {
        return .{.INVALID, reason = "C floating-to-unsigned-integer conversion is outside the target range"};
    }
    bits_result := magnitude;
    if decoded.sign && magnitude != 0 bits_result = (~magnitude) + 1;
    return .{status = .VALUE, value = .{target, bits_result & width_mask}};
}

c_float_result_truth :: (value: C_Integer_Result) -> bool {
    return ifx value.is_float then c_float_truth(value.float_width, value.float_bits)
        else value.value.bits != 0;
}

c_float_result_from_integer :: (width: u8, value: C_Integer_Value, type_owner: *Declaration = null) -> C_Integer_Result {
    converted := c_float_from_integer(width, value);
    return .{.VALUE, is_float = true, float_width = width, float_bits = converted.bits, float_type_owner = type_owner};
}

c_float_result_convert :: (
    source_width: u8,
    source_bits: u64,
    target_width: u8,
    type_owner: *Declaration = null,
) -> C_Integer_Result {
    converted := c_float_convert_format(source_width, source_bits, target_width);
    return .{.VALUE, is_float = true, float_width = target_width, float_bits = converted.bits, float_type_owner = type_owner};
}

c_float_result_operation :: (
    operation: string,
    width: u8,
    left_bits: u64,
    right_bits: u64,
) -> C_Float_Result {
    if operation == "+" return c_float_add(width, left_bits, right_bits);
    if operation == "-" return c_float_subtract(width, left_bits, right_bits);
    if operation == "*" return c_float_multiply(width, left_bits, right_bits);
    return c_float_divide(width, left_bits, right_bits);
}

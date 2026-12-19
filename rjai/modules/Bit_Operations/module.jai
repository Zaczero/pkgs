#scope_export;

// Positions count from one at the least significant bit. Zero has no position.
bit_scan_forward :: (value: u32) -> s32 { return first_set_bit(value); }
bit_scan_reverse :: (value: u32) -> s32 { return last_set_bit(value); }
bit_scan_forward :: (value: u64) -> s32 { return first_set_bit(value); }
bit_scan_reverse :: (value: u64) -> s32 { return last_set_bit(value); }

// Signed words, including Bit_Array slots, carry bits in the sign position.
bit_scan_forward :: (value: s8) -> s32 { return first_set_bit(cast(u32) cast,no_check(u8) value); }
bit_scan_reverse :: (value: s8) -> s32 { return last_set_bit(cast(u32) cast,no_check(u8) value); }
bit_scan_forward :: (value: s16) -> s32 { return first_set_bit(cast(u32) cast,no_check(u16) value); }
bit_scan_reverse :: (value: s16) -> s32 { return last_set_bit(cast(u32) cast,no_check(u16) value); }
bit_scan_forward :: (value: s32) -> s32 { return first_set_bit(cast,no_check(u32) value); }
bit_scan_reverse :: (value: s32) -> s32 { return last_set_bit(cast,no_check(u32) value); }
bit_scan_forward :: (value: s64) -> s32 { return first_set_bit(cast,no_check(u64) value); }
bit_scan_reverse :: (value: s64) -> s32 { return last_set_bit(cast,no_check(u64) value); }

bit_scan_forward :: (value: $T) -> s32 #no_context
#modify { return is_scannable_flags(T); } {
    return first_set_bit(flag_bits(value));
}
bit_scan_reverse :: (value: $T) -> s32 #no_context
#modify { return is_scannable_flags(T); } {
    return last_set_bit(flag_bits(value));
}

// Count the bits of the original width, without sign extension.
popcount :: (value: u8) -> s32 { return cast(s32) count_bits(value); }
popcount :: (value: s8) -> s32 { return popcount(cast,no_check(u8) value); }
popcount :: (value: u16) -> s32 { return cast(s32) count_bits(value); }
popcount :: (value: s16) -> s32 { return popcount(cast,no_check(u16) value); }
popcount :: (value: u32) -> s32 { return cast(s32) count_bits(value); }
popcount :: (value: s32) -> s32 { return popcount(cast,no_check(u32) value); }
popcount :: (value: u64) -> s32 { return cast(s32) count_bits(value); }
popcount :: (value: s64) -> s32 { return popcount(cast,no_check(u64) value); }

byte_swap :: (value: u16) -> u16 #intrinsic "llvm.bswap.i16";
byte_swap :: (value: u32) -> u32 #intrinsic "llvm.bswap.i32";
byte_swap :: (value: u64) -> u64 #intrinsic "llvm.bswap.i64";

// Reverse the representation, not the numeric value. Preserve signed bits,
// unnamed enum values and floating-point payloads. One byte is unchanged.
byte_swap :: (value: $T) -> T #no_context
#modify {
    return is_byte_swappable(T);
} {
    #if size_of(T) == 1 return value;
    else {
        #assert size_of(T) == 2 || size_of(T) == 4 || size_of(T) == 8;
        Bits :: ifx size_of(T) == 2 then u16 else ifx size_of(T) == 4 then u32 else u64;
        swapped := byte_swap((cast(*Bits) *value).*);
        return (cast(*T) *swapped).*;
    }
}

byte_swap_in_place :: inline (value: *$T) #no_context
#modify {
    return is_byte_swappable(T);
} {
    value.* = byte_swap(value.*);
}

// Rotation counts are reduced modulo the operand width, including negative counts.
rotate_left :: (value: u8, count: int) -> u8 {
    return funnel_left(value, value, cast,trunc(u8) count);
}
rotate_right :: (value: u8, count: int) -> u8 {
    return funnel_right(value, value, cast,trunc(u8) count);
}
rotate_left :: (value: u16, count: int) -> u16 {
    return funnel_left(value, value, cast,trunc(u16) count);
}
rotate_right :: (value: u16, count: int) -> u16 {
    return funnel_right(value, value, cast,trunc(u16) count);
}
rotate_left :: (value: u32, count: int) -> u32 {
    return funnel_left(value, value, cast,trunc(u32) count);
}
rotate_right :: (value: u32, count: int) -> u32 {
    return funnel_right(value, value, cast,trunc(u32) count);
}
rotate_left :: (value: u64, count: int) -> u64 {
    return funnel_left(value, value, cast,trunc(u64) count);
}
rotate_right :: (value: u64, count: int) -> u64 {
    return funnel_right(value, value, cast,trunc(u64) count);
}

#scope_file;
first_set_bit :: (value: $T) -> s32 #no_context {
    if value == 0 return 0;
    return 1 + cast(s32) trailing_zeros(value, false);
}
last_set_bit :: (value: $T) -> s32 #no_context {
    return 8 * size_of(T) - cast(s32) leading_zeros(value, false);
}

is_scannable_flags :: (T: Type) -> bool #no_context {
    info := cast(*Type_Info) T;
    if info == null || info.type != .ENUM || info.runtime_size > size_of(u64) return false;
    return ((cast(*Type_Info_Enum) info).enum_type_flags & .FLAGS) != 0;
}

flag_bits :: (value: $T) -> u64 #no_context {
    // Interpret signed backing bits at their original width before widening.
    Bits :: ifx size_of(T) == 1 then u8 else ifx size_of(T) == 2 then u16
            else ifx size_of(T) == 4 then u32 else u64;
    return cast,trunc(Bits) value;
}

is_byte_swappable :: (T: Type) -> bool #no_context {
    // A contextual argument can leave T unbound during overload selection.
    info := cast(*Type_Info) T;
    return info != null && (info.type == .INTEGER || info.type == .ENUM || T == float32 || T == float64);
}

count_bits :: (value: u8) -> u8 #intrinsic "llvm.ctpop.i8";
funnel_left :: (a: u8, b: u8, count: u8) -> u8 #intrinsic "llvm.fshl.i8";
funnel_right :: (a: u8, b: u8, count: u8) -> u8 #intrinsic "llvm.fshr.i8";
count_bits :: (value: u16) -> u16 #intrinsic "llvm.ctpop.i16";
funnel_left :: (a: u16, b: u16, count: u16) -> u16 #intrinsic "llvm.fshl.i16";
funnel_right :: (a: u16, b: u16, count: u16) -> u16 #intrinsic "llvm.fshr.i16";
count_bits :: (value: u32) -> u32 #intrinsic "llvm.ctpop.i32";
leading_zeros :: (value: u32, zero_is_poison: bool) -> u32 #intrinsic "llvm.ctlz.i32";
trailing_zeros :: (value: u32, zero_is_poison: bool) -> u32 #intrinsic "llvm.cttz.i32";
funnel_left :: (a: u32, b: u32, count: u32) -> u32 #intrinsic "llvm.fshl.i32";
funnel_right :: (a: u32, b: u32, count: u32) -> u32 #intrinsic "llvm.fshr.i32";
count_bits :: (value: u64) -> u64 #intrinsic "llvm.ctpop.i64";
leading_zeros :: (value: u64, zero_is_poison: bool) -> u64 #intrinsic "llvm.ctlz.i64";
trailing_zeros :: (value: u64, zero_is_poison: bool) -> u64 #intrinsic "llvm.cttz.i64";
funnel_left :: (a: u64, b: u64, count: u64) -> u64 #intrinsic "llvm.fshl.i64";
funnel_right :: (a: u64, b: u64, count: u64) -> u64 #intrinsic "llvm.fshr.i64";

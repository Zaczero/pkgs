// PCG32 XSH-RR and the primary full-width PCG64i
// RXS-M-XS output share one set-sequence 64-bit LCG transition.
#scope_export;

// Public state representation. `stream` stores the low 63 bits of
// the PCG sequence selector; the odd LCG increment is derived on each step.
PCG_State :: struct {
    state: u64 = 0x853c49e6748fea9b;
    stream: u64 = 0x6d1f1ce5ca5caded;
}

// Ambient owner: Context copies carry independent copies of this
// reproducible stream; they do not share a global generator.
#add_context pcg_state: PCG_State;

// Scalar seed convention uses the primary PCG demonstration's
// default stream. The two-argument form chooses both sequence components.
random_seed :: (seed: u64, stream: u64 = 54) {
    pcg_seed(*context.pcg_state, seed, stream);
}

random_seed :: (state: *PCG_State, seed: u64, stream: u64 = 54) #no_context {
    pcg_seed(state, seed, stream);
}

// Platform seeding returns false without changing state when its
// native entropy provider is unavailable or fails. CTFE and wasm use the
// fixed primary PCG vector seed, avoiding an undeclared entropy import.
random_seed :: () -> bool {
    return pcg_seed_automatically(*context.pcg_state);
}

random_seed :: (state: *PCG_State) -> bool #no_context {
    return pcg_seed_automatically(state);
}

// Type selector follows the primary PCG32 output by default. Explicit
// u64 selects the primary pcg64i permutation on the same transition.
random_get :: ($T: Type = u32) -> T
#modify {
    if T == u32 || T == u64 return true;
    return false, PCG_RAW_TYPE_ERROR;
}
{
    #if T == u32 {
        return pcg_next_u32(*context.pcg_state);
    } else {
        return pcg_next_u64(*context.pcg_state);
    }
}

random_get :: (state: *PCG_State, $T: Type = u32) -> T
#no_context
#modify {
    if T == u32 || T == u64 return true;
    return false, PCG_RAW_TYPE_ERROR;
}
{
    #if T == u32 {
        return pcg_next_u32(state);
    } else {
        return pcg_next_u64(state);
    }
}

// Bounded operation preserves one u32 expected type for calls such
// as random_get_within_bound(xx array.count); rejection follows PCG32.
random_get_within_bound :: (bound: u32) -> u32 {
    return pcg_bounded_u32(*context.pcg_state, bound);
}

random_get_within_bound :: (state: *PCG_State, bound: u32) -> u32 #no_context {
    return pcg_bounded_u32(state, bound);
}

// Numeric domain: half-open ranges over primitive integer and float
// types only. Distinct types and enums require explicit conversion.
random_get_within_range :: (minimum: $T, maximum: T) -> T
#modify {
    if T == s8 || T == s16 || T == s32 || T == s64
       || T == u8 || T == u16 || T == u32 || T == u64
       || T == float32 || T == float64 {
        return true;
    }
    return false, PCG_RANGE_TYPE_ERROR;
}
{
    return pcg_within_range(*context.pcg_state, minimum, maximum);
}

random_get_within_range :: (state: *PCG_State, minimum: $T, maximum: T) -> T
#no_context
#modify {
    if T == s8 || T == s16 || T == s32 || T == s64
       || T == u8 || T == u16 || T == u32 || T == u64
       || T == float32 || T == float64 {
        return true;
    }
    return false, PCG_RANGE_TYPE_ERROR;
}
{
    return pcg_within_range(state, minimum, maximum);
}

// A baked float width chooses the exact 24- or
// 53-bit binary fraction grid; omission selects float32.
random_get_zero_to_one :: ($T: Type = float32) -> T
#modify {
    if T == float32 || T == float64 return true;
    return false, PCG_UNIT_TYPE_ERROR;
}
{
    #if T == float32 {
        return pcg_unit_float32(*context.pcg_state);
    } else {
        return pcg_unit_float64(*context.pcg_state);
    }
}

random_get_zero_to_one :: (state: *PCG_State, $T: Type = float32) -> T
#no_context
#modify {
    if T == float32 || T == float64 return true;
    return false, PCG_UNIT_TYPE_ERROR;
}
{
    #if T == float32 {
        return pcg_unit_float32(state);
    } else {
        return pcg_unit_float64(state);
    }
}

// Delta is modular: U64_MAX advances backwards by one transition.
random_advance :: (delta: u64) {
    pcg_advance(*context.pcg_state, delta);
}

random_advance :: (state: *PCG_State, delta: u64) #no_context {
    pcg_advance(state, delta);
}

#scope_file;

// Diagnostic text is shared by both ambient and explicit overloads.
PCG_RAW_TYPE_ERROR :: "random_get requires T to be u32 or u64.";
PCG_RANGE_TYPE_ERROR :: "T must be s8, s16, s32, s64, u8, u16, u32, u64, float32, or float64.";
PCG_UNIT_TYPE_ERROR :: "random_get_zero_to_one requires T to be float32 or float64.";
PCG_STREAM_MASK :: cast(u64) 0x7fff_ffff_ffff_ffff;
PCG_MULTIPLIER :: cast(u64) 6364136223846793005;
PCG_QNAN32 :: cast(float32) 0h7fc00000;
PCG_QNAN64 :: cast(float64) 0h7ff80000_00000000;
PCG_FLOAT32_SIGN :: cast(u32) 0x80000000;
PCG_FLOAT32_EXPONENT :: cast(u32) 0x7f800000;
PCG_FLOAT64_SIGN :: cast(u64) 0x8000000000000000;
PCG_FLOAT64_EXPONENT :: cast(u64) 0x7ff0000000000000;

PCG_Float_Bits32 :: union {
    value: float32;
    bits: u32;
}

PCG_Float_Bits64 :: union {
    value: float64;
    bits: u64;
}

// These modular transition/seed/advance owners use #no_aoc because wraparound
// is the PCG recurrence, not an overflow failure.
pcg_step :: (state: *PCG_State) -> u64 #no_context #no_aoc {
    old_state := state.state;
    increment := ((state.stream & PCG_STREAM_MASK) << 1) | 1;
    state.state = old_state * PCG_MULTIPLIER + increment;
    return old_state;
}

pcg_seed :: (state: *PCG_State, seed: u64, stream: u64) #no_context #no_aoc {
    state.state = 0;
    state.stream = stream & PCG_STREAM_MASK;
    pcg_step(state);
    state.state += seed;
    pcg_step(state);
}

pcg_advance :: (state: *PCG_State, delta: u64) #no_context #no_aoc {
    accumulated_multiplier: u64 = 1;
    accumulated_plus: u64 = 0;
    current_multiplier := PCG_MULTIPLIER;
    current_plus := ((state.stream & PCG_STREAM_MASK) << 1) | 1;
    remaining := delta;

    while remaining > 0 {
        if remaining & 1 {
            accumulated_multiplier *= current_multiplier;
            accumulated_plus = accumulated_plus * current_multiplier + current_plus;
        }
        current_plus = (current_multiplier + 1) * current_plus;
        current_multiplier *= current_multiplier;
        remaining >>= 1;
    }

    state.state = accumulated_multiplier * state.state + accumulated_plus;
}

pcg_next_u32 :: (state: *PCG_State) -> u32 #no_context #no_aoc {
    old_state := pcg_step(state);
    shifted := cast,no_check(u32) (((old_state >> 18) ^ old_state) >> 27);
    rotation := cast(u32) (old_state >> 59);
    result := (shifted >> rotation) | (shifted << ((32 - rotation) & 31));
    return result;
}

pcg_next_u64 :: (state: *PCG_State) -> u64 #no_context #no_aoc {
    old_state := pcg_step(state);
    shift := cast(u32) (old_state >> 59) + 5;
    word := ((old_state >> shift) ^ old_state) * cast(u64) 12605985483714917081;
    result := (word >> 43) ^ word;
    return result;
}

pcg_bounded_u32 :: (state: *PCG_State, bound: u32) -> u32 #no_context #no_aoc {
    // zero-bound behavior is a no-op result rather than a division
    // trap; positive bounds use the primary PCG32 rejection threshold.
    if bound == 0 return 0;
    threshold := (cast(u32) 0 - bound) % bound;
    while true {
        value := pcg_next_u32(state);
        if value >= threshold return value % bound;
    }
}

pcg_bounded_u64 :: (state: *PCG_State, bound: u64) -> u64 #no_context #no_aoc {
    // full-width counterpart uses the bijective primary u64 output
    // and the same exact rejection rule without narrowing the bound.
    if bound == 0 return 0;
    threshold := (cast(u64) 0 - bound) % bound;
    while true {
        value := pcg_next_u64(state);
        if value >= threshold return value % bound;
    }
}

pcg_within_range :: (state: *PCG_State, minimum: $T, maximum: T) -> T #no_context
#modify {
    return T == s8 || T == s16 || T == s32 || T == s64
        || T == u8 || T == u16 || T == u32 || T == u64
        || T == float32 || T == float64;
}
{
    #if T == float32 {
        return pcg_within_float32(state, minimum, maximum);
    } else #if T == float64 {
        return pcg_within_float64(state, minimum, maximum);
    } else {
        return pcg_within_integer(state, minimum, maximum);
    }
}

pcg_within_integer :: (state: *PCG_State, minimum: $T, maximum: T) -> T #no_context #no_aoc
#modify {
    return T == s8 || T == s16 || T == s32 || T == s64
        || T == u8 || T == u16 || T == u32 || T == u64;
}
{
    // Integer intervals are half-open; an empty or reversed interval
    // returns its lower endpoint and does not advance the stream.
    if minimum >= maximum return minimum;

    minimum_word := cast,no_check(u64) minimum;
    maximum_word := cast,no_check(u64) maximum;
    span := maximum_word - minimum_word;
    offset: u64;

    #if T == s8 || T == s16 || T == s32 || T == u8 || T == u16 || T == u32 {
        offset = cast(u64) pcg_bounded_u32(state, cast(u32) span);
    } else {
        offset = pcg_bounded_u64(state, span);
    }

    return cast,trunc(T) (minimum_word + offset);
}

pcg_within_float32 :: (state: *PCG_State, minimum: float32, maximum: float32) -> float32 #no_context {
    // Nonfinite endpoints yield canonical NaN without consuming
    // state; finite intervals are half-open after narrowing.
    if !pcg_float32_is_finite(minimum) || !pcg_float32_is_finite(maximum) {
        return PCG_QNAN32;
    }
    if minimum >= maximum return minimum;

    unit := cast(float64) pcg_unit_float32(state);
    if unit == 0 return minimum;
    lower := cast(float64) minimum;
    upper := cast(float64) maximum;
    lower_bits := pcg_float32_bits(minimum);
    upper_bits := pcg_float32_bits(maximum);
    candidate: float64;
    if (lower_bits & PCG_FLOAT32_SIGN) != (upper_bits & PCG_FLOAT32_SIGN) {
        candidate = (1.0 - unit) * lower + unit * upper;
    } else {
        candidate = lower + unit * (upper - lower);
    }

    result := cast(float32) candidate;
    if result < minimum return minimum;
    if result >= maximum return pcg_next_down_float32(maximum);
    return result;
}

pcg_within_float64 :: (state: *PCG_State, minimum: float64, maximum: float64) -> float64 #no_context {
    // Nonfinite endpoints yield canonical NaN without consuming
    // state; finite intervals are half-open after interpolation.
    if !pcg_float64_is_finite(minimum) || !pcg_float64_is_finite(maximum) {
        return PCG_QNAN64;
    }
    if minimum >= maximum return minimum;

    unit := pcg_unit_float64(state);
    if unit == 0 return minimum;
    lower_bits := pcg_float64_bits(minimum);
    upper_bits := pcg_float64_bits(maximum);
    result: float64;
    if (lower_bits & PCG_FLOAT64_SIGN) != (upper_bits & PCG_FLOAT64_SIGN) {
        result = (1.0 - unit) * minimum + unit * maximum;
    } else {
        result = minimum + unit * (maximum - minimum);
    }

    if result < minimum return minimum;
    if result >= maximum return pcg_next_down_float64(maximum);
    return result;
}

pcg_unit_float32 :: (state: *PCG_State) -> float32 #no_context {
    // Grid uses the high 24 output bits so every value is exactly
    // representable and the upper endpoint remains excluded.
    value := pcg_next_u32(state) >> 8;
    return cast(float32) value / 16777216.0;
}

pcg_unit_float64 :: (state: *PCG_State) -> float64 #no_context {
    // Grid uses the high 53 bits of the primary full-width output.
    value := pcg_next_u64(state) >> 11;
    return cast(float64) value / 9007199254740992.0;
}

pcg_float32_bits :: (value: float32) -> u32 #no_context {
    view: PCG_Float_Bits32 = ---;
    view.value = value;
    return view.bits;
}

pcg_float64_bits :: (value: float64) -> u64 #no_context {
    view: PCG_Float_Bits64 = ---;
    view.value = value;
    return view.bits;
}

pcg_float32_is_finite :: (value: float32) -> bool #no_context {
    return (pcg_float32_bits(value) & PCG_FLOAT32_EXPONENT) != PCG_FLOAT32_EXPONENT;
}

pcg_float64_is_finite :: (value: float64) -> bool #no_context {
    return (pcg_float64_bits(value) & PCG_FLOAT64_EXPONENT) != PCG_FLOAT64_EXPONENT;
}

pcg_next_down_float32 :: (value: float32) -> float32 #no_context {
    // bit-neighbor operation corrects final rounding at an open
    // upper endpoint, including signed zero.
    bits := pcg_float32_bits(value);
    if bits == 0 bits = PCG_FLOAT32_SIGN | 1;
    else if bits & PCG_FLOAT32_SIGN bits += 1;
    else bits -= 1;

    view: PCG_Float_Bits32 = ---;
    view.bits = bits;
    return view.value;
}

pcg_next_down_float64 :: (value: float64) -> float64 #no_context {
    // bit-neighbor operation corrects final rounding at an open
    // upper endpoint, including signed zero.
    bits := pcg_float64_bits(value);
    if bits == 0 bits = PCG_FLOAT64_SIGN | 1;
    else if bits & PCG_FLOAT64_SIGN bits += 1;
    else bits -= 1;

    view: PCG_Float_Bits64 = ---;
    view.bits = bits;
    return view.value;
}

#load "../Basic/entropy.jai";

pcg_seed_automatically :: (state: *PCG_State) -> bool #no_context {
    if #compile_time || OS == .WASM {
        pcg_seed(state, 42, 54);
        return true;
    }
    key: [2]u64;
    if !system_entropy(*key) return false;
    pcg_seed(state, key[0], key[1]);
    return true;
}

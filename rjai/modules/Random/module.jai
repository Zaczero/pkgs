#scope_export;

// The ambient generator is `context.random_state`, so a pushed Context copy
// carries its own stream. Explicit states serve independent deterministic
// streams. The field defaults are the state `random_seed(0)` produces, which
// gives an unseeded context a fixed, valid stream.
Random_State :: struct {
    low: u64 = 0x9e3779b97f4a7c15;
    high: u64 = 0xbf58476d1ce4e5b9;
}

#add_context random_state: Random_State;

random_seed :: (seed: u64) {
    random_seed(*context.random_state, seed);
}

random_seed :: (state: *Random_State, initial: u64) {
    seed(state, initial);
}

random_seed :: (state: *Random_State, initial: Random_State) {
    seed(state, initial);
}

// Keep both words of signed seeds, including the sign bit of an Apollo time.
random_seed :: (seed: Basic.S128) {
    random_seed(*context.random_state, seed);
}

random_seed :: (state: *Random_State, initial: Basic.S128) {
    seed(state, Random_State.{initial.low, cast,no_check(u64) initial.high});
}

random_get :: () -> u64 {
    return random_get(*context.random_state);
}

random_get :: (state: *Random_State) -> u64 {
    return next_u64(state);
}

random_get_zero_to_one :: () -> float32 {
    // Draw on the binary32 grid so rounding cannot produce the upper endpoint.
    return cast(float32) (random_get() >> 40) / 16777216.0;
}

random_get_zero_to_one :: (state: *Random_State) -> float64 {
    return next_float(state);
}

random_get_zero_to_one_new :: () -> float64 {
    return random_get_zero_to_one_new(*context.random_state);
}

random_get_zero_to_one_new :: (state: *Random_State) -> float64 {
    return next_float(state);
}

random_get_zero_to_one_open :: (state: *Random_State) -> float64 {
    return next_float(state);
}

random_get_zero_to_one_open :: () -> float64 {
    return random_get_zero_to_one_open(*context.random_state);
}

random_get_within_range :: (min: float, max: float) -> float {
    return random_get_within_range(*context.random_state, min, max);
}

// Scale in float64 so the difference of two finite float bounds remains
// representable, then round the draw to the requested float range.
random_get_within_range :: (state: *Random_State, min: float, max: float) -> float {
    return cast(float) within_range(state, min, max);
}

seed :: (state: *Random_State, initial: u64) {
    // Mask before shifting so compile-time checked arithmetic still has the
    // wrapping u64 result required by the generator.
    state.low = initial ^ 0x9e3779b97f4a7c15;
    state.high = ((initial & 0x7fffffffffffffff) << 1) ^ 0xbf58476d1ce4e5b9;
    if state.low == 0 && state.high == 0 state.high = 1;
}

seed :: (state: *Random_State, initial: Random_State) {
    state.* = initial;
    if state.low == 0 && state.high == 0 state.high = 1;
}

next_u64 :: (state: *Random_State) -> u64 {
    low_word := state.low;
    high_word := state.high;
    state.low = high_word;
    low_word ^= (low_word & 0x1ffffffffff) << 23;
    state.high = low_word ^ high_word ^ (low_word >> 17) ^ (high_word >> 26);
    return state.high ^ high_word;
}

next_float :: (state: *Random_State) -> float64 {
    // Use the 53 significant bits representable by float64.  The result is in
    // [0, 1), so it is suitable for index/range scaling without an upper-edge
    // special case.
    return cast(float64) (next_u64(state) >> 11) / 9007199254740992.0;
}

within_range :: (state: *Random_State, minimum: float64, maximum: float64) -> float64 {
    t := next_float(state);
    if minimum < 0 && maximum > 0 {
        return (1.0 - t) * minimum + t * maximum;
    }
    return minimum + (maximum - minimum) * t;
}

// Integer bounds are exclusive. A zero bound returns zero without consuming
// state; nonzero bounds reject the short tail so every returned residue has
// the same number of representatives from the u64 source domain.
within_bound :: (bound: u64) -> u64 {
    return within_bound(*context.random_state, bound);
}

within_bound :: (state: *Random_State, bound: u64) -> u64 {
    if bound == 0 return 0;
    threshold := ((~bound) + 1) % bound;
    while true {
        candidate := next_u64(state);
        if candidate >= threshold return candidate % bound;
    }
    return 0;
}

random_get_within_bound :: (bound: u64) -> u64 {
    return within_bound(bound);
}

random_get_within_bound :: (state: *Random_State, bound: u64) -> u64 {
    return within_bound(state, bound);
}

#scope_file
Basic :: #import "Basic";

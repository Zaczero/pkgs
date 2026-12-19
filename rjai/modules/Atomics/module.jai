#scope_export;

// The address must be naturally aligned for its scalar type.
atomic_load_acquire :: (address: *$T) -> T #no_context #intrinsic;
atomic_store_release :: (address: *$T, value: T) #no_context #intrinsic;

atomic_read :: (address: *$T) -> T #no_context { return atomic_load_acquire(address); }
atomic_write :: (address: *$T, value: T) #no_context { atomic_store_release(address, value); }

atomic_add :: (address: *$T, value: T) -> T #no_context #no_aoc {
    old: T;
    while true {
        success, observed := compare_and_swap(address, old, old + value);
        if success return old;
        old = observed;
    }
    return old;
}

atomic_swap :: (address: *$T, value: T) -> T #no_context {
    old: T;
    while true {
        success, observed := compare_and_swap(address, old, value);
        if success return old;
        old = observed;
    }
    return old;
}

// Arithmetic wraps at the operand width; every RMW returns the prior value.
atomic_increment :: (address: *$T) -> T #no_context {
    one: T = 1;
    return atomic_add(address, one);
}

atomic_decrement :: (address: *$T) -> T #no_context #no_aoc {
    old: T;
    one: T = 1;
    while true {
        success, observed := compare_and_swap(address, old, old - one);
        if success return old;
        old = observed;
    }
    return old;
}

// Set one bit and report the previous bit value. Negative indices address
// bits from the most-significant end, as in the documented fallback used by
// non-x64 callers.
atomic_bit_test_and_set :: (address: *$T, index: s64) -> bool #no_context {
    size := size_of(T);
    total_bits := size * 8;
    bit_index := index;
    if bit_index < 0 bit_index = total_bits + bit_index;
    if bit_index < 0 || bit_index >= total_bits return false;

    bit_shift := cast(u64) bit_index;
    mask: u64 = cast(u64) 1 << bit_shift;
    old := atomic_read(address);
    while true {
        old_bits := cast,no_check(u64) old;
        if old_bits & mask return true;
        desired: T = cast,no_check(T) (old_bits | mask);
        success, observed := compare_and_swap(address, old, desired);
        if success return false;
        old = observed;
    }
    return false;
}

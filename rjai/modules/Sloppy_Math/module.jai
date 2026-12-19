#scope_export;

// Derive integer endpoints from the representation so every declared
// integer width uses its own signedness and range.
max_of_type :: ($T: Type) -> T {
    integer_info := cast(*Type_Info_Integer) type_info(T);
    if integer_info.signed {
        sign_bit := cast(u64) 1 << (integer_info.runtime_size * 8 - 1);
        return cast(T) (sign_bit - 1);
    }
    return ~cast(T) 0;
}

min_of_type :: ($T: Type) -> T {
    integer_info := cast(*Type_Info_Integer) type_info(T);
    if !integer_info.signed return cast(T) 0;
    sign_bit := cast(u64) 1 << (integer_info.runtime_size * 8 - 1);
    return cast,no_check(T) sign_bit;
}

// Closeness uses |a-b| <= epsilon * max(1, |a|, |b|).
// The default epsilon is 1e-5; NaN is never close, including to itself.
values_are_close :: (a: float32, b: float32, epsilon: float32 = 0.00001) -> bool {
    if a != a || b != b return false;
    if a == b return true;
    if (a != 0.0 && a == a * 2.0) || (b != 0.0 && b == b * 2.0) return false;
    difference := a - b;
    if difference < 0 difference = -difference;
    magnitude := 1.0;
    abs_a := a; if abs_a < 0 abs_a = -abs_a;
    abs_b := b; if abs_b < 0 abs_b = -abs_b;
    if abs_a > magnitude magnitude = abs_a;
    if abs_b > magnitude magnitude = abs_b;
    return difference <= epsilon * magnitude;
}

values_are_close :: (a: float64, b: float64, epsilon: float64 = 0.000000000001) -> bool {
    if a != a || b != b return false;
    if a == b return true;
    if (a != 0.0 && a == a * 2.0) || (b != 0.0 && b == b * 2.0) return false;
    difference := a - b;
    if difference < 0 difference = -difference;
    magnitude: float64 = 1.0;
    abs_a := a; if abs_a < 0 abs_a = -abs_a;
    abs_b := b; if abs_b < 0 abs_b = -abs_b;
    if abs_a > magnitude magnitude = abs_a;
    if abs_b > magnitude magnitude = abs_b;
    return difference <= epsilon * magnitude;
}

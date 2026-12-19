#scope_file;
string_digit_value :: (c: u8) -> int {
    if c >= #char "0" && c <= #char "9" return cast(int) c - #char "0";
    if c >= #char "A" && c <= #char "Z" return cast(int) c - #char "A" + 10;
    if c >= #char "a" && c <= #char "z" return cast(int) c - #char "a" + 10;
    return -1;
}

#scope_export
// Parse an integer prefix. Returns the value, success and the remaining input.
// The remainder borrows the original bytes.
string_to_int :: (value: string) -> int, bool, string {
    return string_to_int(value, 10, int);
}

string_to_int :: (value: string, base: int) -> int, bool, string {
    return string_to_int(value, base, int);
}

// Parse an integer prefix. Returns the value, success and a borrowed suffix.
// To require a complete field, check success && !rest.count.
to_integer :: (value: string, base: int = 10) -> int, bool, string {
    return string_to_int(value, base, int);
}

// Parse directly into the destination range. Failure consumes no input.
string_to_int :: (value: string, base: int = 10, $T: Type) -> T, bool, string {
    if value.count <= 0 || !value.data return 0, false, .{0, value.data};
    if base < 2 || base > 36 return 0, false, value;
    index := 0;
    while index < value.count && (value[index] == #char " " || value[index] == #char "\t") index += 1;
    negative := false;
    Magnitude :: ifx size_of(T) > size_of(u64) then u128 else u64;
    limit: Magnitude;
    #if type_info(T).signed {
        if index < value.count && (value[index] == #char "-" || value[index] == #char "+") {
            negative = value[index] == #char "-";
            index += 1;
            while index < value.count && (value[index] == #char " " || value[index] == #char "\t") index += 1;
        }
        limit = cast(Magnitude) 1 << (size_of(T) * 8 - 1);
        if !negative limit -= 1;
    } else {
        limit = cast(Magnitude) (~cast(T) 0);
    }
    radix := cast(Magnitude) base;
    before := limit / radix;
    last := limit % radix;
    magnitude: Magnitude = 0;
    first := index;
    while index < value.count {
        digit := string_digit_value(value[index]);
        if digit < 0 || digit >= base break;
        part := cast(Magnitude) digit;
        if magnitude > before || (magnitude == before && part > last)
            return 0, false, value;
        magnitude = magnitude * radix + part;
        index += 1;
    }
    if index == first return 0, false, value;
    rest := string.{value.count - index, value.data + index};
    #if type_info(T).signed {
        // Negate one less so the signed minimum never needs a positive counterpart.
        if negative && magnitude > 0
            return -cast(T) (magnitude - 1) - 1, true, rest;
    }
    return cast(T) magnitude, true, rest;
}

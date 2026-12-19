#scope_export;

// Fixed arrays expose
// their inline storage, while views and resizable arrays begin with the shared
// count/data descriptor in Preload.
get_array_count_and_data :: (value_pointer: *void, array_info: *Type_Info_Array) -> int, *void {
    if array_info.array_type == .FIXED {
        return array_info.array_count, value_pointer;
    }

    array := cast(*Array_View_64) value_pointer;
    return array.count, cast(*void) array.data;
}

// Names are case-sensitive. A miss returns (0, false). The reverse lookup
// uses the first declared alias; combined flags need an exact declared mask.
// Only 1-, 2-, 4- and 8-byte enum storage can be represented exactly by
// this carrier. Unsupported widths return (0, false), even for a known name.
enum_name_to_value :: (info: *Type_Info_Enum, name: string) -> s64, bool {
    if name == "_" || !enum_size_fits_carrier(info.runtime_size) return 0, false;
    for enum_name, index: info.names {
        if enum_name == name return info.values[index], true;
    }
    return 0, false;
}

enum_name_to_value :: ($T: Type, name: string) -> T, bool {
    #assert type_info(T).type == .ENUM;
    info := cast(*Type_Info_Enum) type_info(T);
    value, found := enum_name_to_value(info, name);
    return cast, no_check(T) value, found;
}

// Exact lookup in the s64 carrier (all bits preserved for u64). Returns an
// empty string on a miss or when the enum storage width is unsupported.
enum_value_to_name :: (info: *Type_Info_Enum, value: s64) -> string {
    if !enum_size_fits_carrier(info.runtime_size) return "";
    for enum_value, index: info.values {
        if enum_value == value && info.names[index] != "_" return info.names[index];
    }
    return "";
}

enum_value_to_name :: (value: $T) -> string {
    #assert type_info(T).type == .ENUM;
    info := cast(*Type_Info_Enum) type_info(T);
    return enum_value_to_name(info, cast, no_check(s64) value);
}

signed_integer_range_from_size :: (size: s64) -> s64, s64 {
    if size <= 1 return -128, 127;
    if size == 2 return -32768, 32767;
    if size <= 4 return -2147483648, 2147483647;
    return -9223372036854775808, 9223372036854775807;
}

unsigned_integer_range_from_size :: (size: s64) -> u64, u64 {
    if size <= 0 return 0, 0;
    if size == 1 return 0, 255;
    if size == 2 return 0, 65535;
    if size <= 4 return 0, 4294967295;
    return 0, 18446744073709551615;
}

// Stores only when the value fits. Bounds are clipped to the input
// carrier where the destination has a larger positive range.
range_check_and_store :: (value: s64, info: *Type_Info_Integer, pointer: *void) -> bool, s64, s64 {
    low, high: s64;
    if info.signed {
        low, high = signed_integer_range_from_size(info.runtime_size);
    } else if info.runtime_size >= 8 {
        high = 9223372036854775807;
    } else {
        unsigned_low, unsigned_high := unsigned_integer_range_from_size(info.runtime_size);
        low = cast(s64) unsigned_low;
        high = cast(s64) unsigned_high;
    }
    if value < low || value > high return false, low, high;
    if info.signed {
        if info.runtime_size == 1 { typed_pointer := cast(*s8) pointer; typed_pointer.* = cast(s8) value; }
        else if info.runtime_size == 2 { typed_pointer := cast(*s16) pointer; typed_pointer.* = cast(s16) value; }
        else if info.runtime_size == 4 { typed_pointer := cast(*s32) pointer; typed_pointer.* = cast(s32) value; }
        else if info.runtime_size == 8 { typed_pointer := cast(*s64) pointer; typed_pointer.* = value; }
        else if info.runtime_size == 16 { (cast(*s128) pointer).* = cast(s128) value; }
        else return false, low, high;
    } else {
        if info.runtime_size == 1 { typed_pointer := cast(*u8) pointer; typed_pointer.* = cast(u8) value; }
        else if info.runtime_size == 2 { typed_pointer := cast(*u16) pointer; typed_pointer.* = cast(u16) value; }
        else if info.runtime_size == 4 { typed_pointer := cast(*u32) pointer; typed_pointer.* = cast(u32) value; }
        else if info.runtime_size == 8 { typed_pointer := cast(*u64) pointer; typed_pointer.* = cast(u64) value; }
        else if info.runtime_size == 16 { (cast(*u128) pointer).* = cast(u128) value; }
        else return false, low, high;
    }
    return true, low, high;
}

range_check_and_store :: (value: u64, info: *Type_Info_Integer, pointer: *void) -> bool, u64, u64 {
    low, high := unsigned_integer_range_from_size(info.runtime_size);
    if info.signed && info.runtime_size <= 8 {
        _, signed_high := signed_integer_range_from_size(info.runtime_size);
        high = cast(u64) signed_high;
    }
    if value < low || value > high return false, low, high;
    if info.runtime_size == 1 { typed_pointer := cast(*u8) pointer; typed_pointer.* = cast(u8) value; }
    else if info.runtime_size == 2 { typed_pointer := cast(*u16) pointer; typed_pointer.* = cast(u16) value; }
    else if info.runtime_size == 4 { typed_pointer := cast(*u32) pointer; typed_pointer.* = cast(u32) value; }
    else if info.runtime_size == 8 { typed_pointer := cast(*u64) pointer; typed_pointer.* = value; }
    else if info.runtime_size == 16 { (cast(*u128) pointer).* = cast(u128) value; }
    else return false, low, high;
    return true, low, high;
}

// Reads an enum of the descriptor's storage type. Signed values are sign
// extended; u64 values retain all their bits. Returns zero without reading
// the pointer for an unsupported width (1, 2, 4 and 8 bytes are supported).
get_enum_value :: (pointer: *void, info: *Type_Info_Enum) -> s64 {
    if !enum_size_fits_carrier(info.runtime_size) return 0;
    if info.internal_type.signed {
        if info.runtime_size == 1 { typed_pointer := cast(*s8) pointer; return cast(s64) typed_pointer.*; }
        if info.runtime_size == 2 { typed_pointer := cast(*s16) pointer; return cast(s64) typed_pointer.*; }
        if info.runtime_size == 4 { typed_pointer := cast(*s32) pointer; return cast(s64) typed_pointer.*; }
        typed_pointer := cast(*s64) pointer;
        return typed_pointer.*;
    }
    if info.runtime_size == 1 { typed_pointer := cast(*u8) pointer; return cast(s64) typed_pointer.*; }
    if info.runtime_size == 2 { typed_pointer := cast(*u16) pointer; return cast(s64) typed_pointer.*; }
    if info.runtime_size == 4 { typed_pointer := cast(*u32) pointer; return cast(s64) typed_pointer.*; }
    typed_pointer := cast(*u64) pointer;
    return cast, no_check(s64) typed_pointer.*;
}

// Stores into enum storage of the descriptor's type, narrowing to the
// storage width or preserving all 64 bits as appropriate. Does not check
// declared values. Unsupported widths leave storage unchanged.
set_enum_value :: (pointer: *void, info: *Type_Info_Enum, value: s64) {
    if !enum_size_fits_carrier(info.runtime_size) return;
    if info.internal_type.signed {
        if info.runtime_size == 1 { typed_pointer := cast(*s8) pointer; typed_pointer.* = cast(s8) value; }
        else if info.runtime_size == 2 { typed_pointer := cast(*s16) pointer; typed_pointer.* = cast(s16) value; }
        else if info.runtime_size == 4 { typed_pointer := cast(*s32) pointer; typed_pointer.* = cast(s32) value; }
        else { typed_pointer := cast(*s64) pointer; typed_pointer.* = value; }
    } else {
        if info.runtime_size == 1 { typed_pointer := cast(*u8) pointer; typed_pointer.* = cast(u8) value; }
        else if info.runtime_size == 2 { typed_pointer := cast(*u16) pointer; typed_pointer.* = cast(u16) value; }
        else if info.runtime_size == 4 { typed_pointer := cast(*u32) pointer; typed_pointer.* = cast(u32) value; }
        else { typed_pointer := cast(*u64) pointer; typed_pointer.* = cast, no_check(u64) value; }
    }
}

// Read one prefix into the writable storage described by any. Integer input
// is decimal s64 even for unsigned or wider storage. String results borrow
// bytes between double quotes; there is no escape processing. On
// failure the destination is unchanged, but the cursor can have consumed a
// number outside the destination's range, an unknown name or an opening quote.
set_value_from_string :: (any: Any, text: *string) -> bool {
    info := any.type;
    slot := any.value_pointer;
    if !info || !slot || !text || text.count <= 0 || !text.data return false;

    if info.type == {
        case .INTEGER; #through;
        case .ENUM;
            // Reflected enum values have only a 64-bit carrier.
            enumeration: *Type_Info_Enum;
            if info.type == .ENUM {
                if !enum_size_fits_carrier(info.runtime_size) return false;
                enumeration = cast(*Type_Info_Enum) info;
            }
            number, parsed := String.parse_int(text);
            if parsed {
                // A range failure belongs to this number. Never try to read
                // the following argument as an enum name instead.
                integer := ifx enumeration then enumeration.internal_type else cast(*Type_Info_Integer) info;
                valid, _, _ := range_check_and_store(number, integer, slot);
                return valid;
            }
            if !enumeration return false;
            token, ok := String.parse_token(text);
            if !ok return false;
            value, found := enum_name_to_value(enumeration, token);
            if !found return false;
            set_enum_value(slot, enumeration, value);
        case .FLOAT;
            if info.runtime_size == 4 {
                number, ok, rest := Basic.string_to_float(text.*);
                if !ok return false;
                text.* = rest;
                (cast(*float32) slot).* = number;
            } else if info.runtime_size == 8 {
                number, ok, rest := Basic.string_to_float64(text.*);
                if !ok return false;
                text.* = rest;
                (cast(*float64) slot).* = number;
            } else return false;
        case .BOOL;
            flag := String.begins_with(text.*, "true");
            if !flag && !String.begins_with(text.*, "false") return false;
            Basic.advance(text, ifx flag then 4 else 5);
            (cast(*bool) slot).* = flag;
        case .STRING;
            if text.data[0] != #char "\"" return false;
            Basic.advance(text);
            length := String.find_index_from_left(text.*, #char "\"");
            if length < 0 return false;
            value := text.*;
            value.count = length;
            Basic.advance(text, length + 1);
            (cast(*string) slot).* = value;
        case; return false;
    }
    return true;
}

// Parse a copy of the cursor.
set_value_from_string :: (any: Any, text: string) -> bool {
    return set_value_from_string(any, *text);
}

#scope_file

enum_size_fits_carrier :: (size: s64) -> bool {
    return size == 1 || size == 2 || size == 4 || size == 8;
}

Basic :: #import "Basic";
String :: #import "String";

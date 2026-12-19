// Match the entire input; each % takes a pointer to a decimal integer,
// float, enum with an 8/16/32/64-bit backing, bool or string.
// Escape a literal percent with \%.
// Captured strings borrow the input. Only publish a complete match,
// in argument order.
#scope_export
scan2 :: (value: string, format: string, outputs: ..Any) -> bool {
    if value.count < 0 || (value.count && !value.data) return false;
    if format.count < 0 || (format.count && !format.data) return false;

    local: [8] Scan_Capture = ---;
    captures: [] Scan_Capture = local;
    if outputs.count > local.count {
        captures = NewArray(outputs.count, Scan_Capture, initialized = false);
        if !captures.data return false;
    }
    defer if outputs.count > local.count array_free(captures);

    field := 0;
    i := 0;
    while i < format.count {
        byte := format[i];
        i += 1;
        if byte == #char "%" {
            if field >= outputs.count return false;
            if !scan_field(*value, slice(format, i, format.count), outputs[field], *captures[field]) return false;
            field += 1;
            continue;
        }
        if byte == #char "\\" && i < format.count && format[i] == #char "%" {
            byte = #char "%";
            i += 1;
        }
        if !value.count || value[0] != byte return false;
        value.data += 1;
        value.count -= 1;
    }
    if value.count || field != outputs.count return false;
    for 0..field-1 {
        slot := *captures[it];
        memcpy(slot.destination, *slot.value, slot.size);
    }
    return true;
}

#scope_file
Scan_Capture :: struct {
    destination: *void;
    size: int;
    value: union {
        text: string;
        small: float32;
        large: float64;
        bits: u64;
        flag: bool;
        enumerator: s64;
    }
}

scan_integer :: (input: *string, slot: *Scan_Capture, $T: Type) -> bool {
    number, ok, rest := string_to_int(input.*, 10, T);
    if !ok return false;
    (cast(*T) *slot.value.bits).* = number;
    input.* = rest;
    return true;
}

scan_field :: (input: *string, suffix: string, output: Any, slot: *Scan_Capture) -> bool {
    if !output.type || output.type.type != .POINTER || !output.value_pointer return false;
    slot.destination = (cast(**void) output.value_pointer).*;
    if !slot.destination return false;
    t := (cast(*Type_Info_Pointer) output.type).pointer_to;
    if !t return false;
    slot.size = t.runtime_size;
    if t == type_info(int) return scan_integer(input, slot, int);
    if t == type_info(s32) return scan_integer(input, slot, s32);
    if t == type_info(u32) return scan_integer(input, slot, u32);
    if t == type_info(u64) return scan_integer(input, slot, u64);
    if t == type_info(u8) return scan_integer(input, slot, u8);
    if t == type_info(s8) return scan_integer(input, slot, s8);
    if t == type_info(u16) return scan_integer(input, slot, u16);
    if t == type_info(s16) return scan_integer(input, slot, s16);
    if t == type_info(float32) {
        number, ok, rest := string_to_float(input.*);
        if !ok return false;
        slot.value.small = number;
        input.* = rest;
        return true;
    }
    if t == type_info(float64) {
        number, ok, rest := string_to_float64(input.*);
        if !ok return false;
        slot.value.large = number;
        input.* = rest;
        return true;
    }
    if t != type_info(string) && t.type != .ENUM && t != type_info(bool) return false;
    // The enum reflection ABI supplies only one s64 word per member.
    if t.type == .ENUM && slot.size > size_of(s64) return false;
    // A nonterminal string ends at the next literal delimiter. Two adjacent
    // captures cannot delimit a string without guessing its extent.
    count := input.count;
    if suffix.count {
        delimiter := suffix[0];
        if delimiter == #char "%" return false;
        if delimiter == #char "\\" && suffix.count > 1 && suffix[1] == #char "%" delimiter = #char "%";
        count = find_index_from_left(input.*, delimiter);
        if count < 0 return false;
    }
    token := slice(input.*, 0, count);
    input.* = slice(input.*, count, input.count);
    if t == type_info(string) {
        slot.value.text = token;
        return true;
    }
    if t == type_info(bool) {
        if token != "true" && token != "false" return false;
        slot.value.flag = token == "true";
        return true;
    }
    info := cast(*Type_Info_Enum) t;
    for info.names {
        if token == it && it != "_" {
            // Reflected enum words carry the backing bits in their low bytes.
            slot.value.enumerator = info.values[it_index];
            return true;
        }
    }
    return false;
}

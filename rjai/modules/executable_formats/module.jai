// Read-only views of executable and object files. A string is a counted byte
// slice, not text. The caller retains the unchanged backing bytes for the
// lifetime of every derived view. Parsers check the header and table envelopes;
// accessors check the selected record, payload and name when requested.
#load "elf.jai";
#load "coff.jai";
#load "macho.jai";

#scope_module

fits :: (bytes: string, offset: u64, size: u64) -> bool {
    if bytes.count < 0 || (bytes.count > 0 && !bytes.data) return false;
    total := cast(u64) bytes.count;
    if offset > total return false;
    return size <= total - offset;
}

// Call only after proving the whole record lies in bytes, including every field.
word :: (bytes: string, offset: u64, width: int, big := false) -> u64 {
    value: u64;
    for i: 0..width-1 {
        index := ifx big then i else width-1-i;
        value = (value << 8) | cast(u64) bytes[cast(int) offset + index];
    }
    return value;
}

view :: (bytes: string, offset: u64, size: u64) -> string, bool {
    if !fits(bytes, offset, size) return "", false;
    if size == 0 return "", true;
    return string.{cast(int) size, bytes.data + cast(int) offset}, true;
}

// The full table is in bounds before multiplication, even for an ELF64 stride.
table_fits :: (bytes: string, offset: u64, stride: u64, count: u64, minimum: u64) -> bool {
    if !fits(bytes, offset, 0) return false;
    if count == 0 return true;
    if stride < minimum || stride == 0 return false;
    return count <= (cast(u64) bytes.count - offset) / stride;
}

record :: (bytes: string, offset: u64, stride: u64, count: u64, index: u64, minimum: u64) -> string, bool {
    if index >= count || !table_fits(bytes, offset, stride, count, minimum) return "", false;
    return view(bytes, offset + index * stride, stride);
}

name_at :: (bytes: string, offset: u64) -> string, bool {
    if !fits(bytes, offset, 1) return "", false;
    end := offset;
    while end < cast(u64) bytes.count {
        if bytes[cast(int) end] == 0 return view(bytes, offset, end - offset);
        end += 1;
    }
    return "", false;
}

fixed_name :: (bytes: string, offset: u64, width: u64) -> string {
    size: u64;
    while size < width && bytes[cast(int)(offset + size)] != 0 size += 1;
    return string.{cast(int) size, bytes.data + cast(int) offset};
}

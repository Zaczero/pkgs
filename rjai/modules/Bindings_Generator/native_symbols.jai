// Inspection only: no code or dependent libraries from the target are loaded.
// All byte views borrow the file; only operation-owned names enter the map.
#scope_module

// Callers frame the complete fixed-size record first. Fields up to 32 bits
// fit in signed file offsets, including products by record widths below.
symbol_field :: (record: string, offset: int, width := 4) -> int {
    value, ok := read_symbol_little_endian(record, offset, width);
    assert(ok && width <= 4);
    return cast(int) value;
}

symbol_string :: (table: string, offset: int) -> string {
    if offset < 0 || offset >= table.count return "";
    end := offset;
    while end < table.count && table[end] != 0 end += 1;
    if end == table.count return "";
    return slice(table, offset, end - offset);
}

// Mach-O prefixes even a C identifier already starting with '_'.
foreign_symbol_name :: (os: Operating_System_Tag, name: string) -> string {
    if os == .MACOS && begins_with(name, "_") return slice(name, 1, name.count - 1);
    return name;
}

Windows_Storage :: enum { DIRECT; DLL_IMPORT; }

store_library_symbol :: (generation: *Generator_State, symbols: *Name_Map, name: string, imported := false) -> bool {
    if !name return false;
    if generation.generator.options.os == .MACOS && !begins_with(name, "_") return true;
    key := foreign_symbol_name(generation.generator.options.os, name);
    if !key || map_contains(symbols, key) return true;
    owned := copy_operation_string(generation, key);
    if !generation.success return false;
    storage: *Windows_Storage;
    if generation.generator.options.os == .WINDOWS {
        storage = ifx imported then *generation.imported_storage else *generation.direct_storage;
    }
    if map_set(symbols, owned, storage) return true;
    report_error(generation, "Bindings_Generator: could not store a library symbol.");
    return false;
}

// Translate a PE RVA to the remaining file-backed bytes of its section.
pe_section_tail :: (data: string, sections: string, rva: int) -> string {
    for i: 0..sections.count / 40 - 1 {
        section := slice(sections, i * 40, 40);
        delta := rva - symbol_field(section, 12);
        size := symbol_field(section, 16);
        if delta < 0 || delta >= size continue;
        offset := symbol_field(section, 20);
        if !offset || size > data.count - offset return "";
        return slice(data, offset + delta, size - delta);
    }
    return "";
}

coff_machine :: (cpu: CPU_Tag) -> int {
    if cpu == .X64 return 0x8664;
    if cpu == .ARM64 return 0xaa64;
    return -1;
}

read_pe_exports :: (generation: *Generator_State, data: string, symbols: *Name_Map) -> bool {
    if data.count < 64 return false;
    start := symbol_field(data, 60);
    coff, ok := checked_byte_slice(data, start, 24);
    if !ok || start < 64 || symbol_field(coff, 0) != 0x4550 return false;
    if symbol_field(coff, 4, 2) != coff_machine(generation.generator.options.cpu) return false;
    if !(symbol_field(coff, 22, 2) & 0x2000) return false; // IMAGE_FILE_DLL
    header, header_ok := checked_byte_slice(data, start + 24, symbol_field(coff, 20, 2));
    if !header_ok || header.count < 112 || symbol_field(header, 0, 2) != 0x20b return false;
    sections, sections_ok := checked_byte_slice(data, start + 24 + header.count, symbol_field(coff, 6, 2) * 40);
    if !sections_ok || !sections return false;
    for i: 0..sections.count / 40 - 1 {
        raw_size := symbol_field(sections, i * 40 + 16);
        raw_offset := symbol_field(sections, i * 40 + 20);
        if raw_size && (!raw_offset || raw_size > data.count - raw_offset) return false;
    }
    directories := symbol_field(header, 108);
    if !directories return true;
    if directories * 8 > header.count - 112 return false;
    export_rva := symbol_field(header, 112);
    size := symbol_field(header, 116);
    if !export_rva && !size return true;
    directory := pe_section_tail(data, sections, export_rva);
    if size < 40 || size > directory.count return false;
    count := symbol_field(directory, 24);
    if !count return true;
    address_count := symbol_field(directory, 20);
    addresses := pe_section_tail(data, sections, symbol_field(directory, 28));
    names := pe_section_tail(data, sections, symbol_field(directory, 32));
    ordinals := pe_section_tail(data, sections, symbol_field(directory, 36));
    if address_count * 4 > addresses.count || count * 4 > names.count || count * 2 > ordinals.count return false;
    for i: 0..count - 1 {
        ordinal := symbol_field(ordinals, i * 2, 2);
        if ordinal >= address_count || !symbol_field(addresses, ordinal * 4) return false;
        tail := pe_section_tail(data, sections, symbol_field(names, i * 4));
        if !store_library_symbol(generation, symbols, symbol_string(tail, 0), imported = true) return false;
    }
    return true;
}

mach_cpu :: (cpu: CPU_Tag) -> int {
    if cpu == .X64 return 0x01000007;
    if cpu == .ARM64 return 0x0100000c;
    return -1;
}

// A universal file can contain either dylibs or whole ar archives. Select
// one slice without recursing into further fat headers.
mach_slice :: (data: string, cpu: CPU_Tag) -> string {
    if data.count < 8 return "";
    magic, _ := read_symbol_big_endian(data, 0, 4);
    if magic != 0xcafebabe && magic != 0xcafebabf return data;
    width := ifx magic == 0xcafebabe then 4 else 8;
    stride := ifx width == 4 then 20 else 32;
    raw_count, _ := read_symbol_big_endian(data, 4, 4);
    count := cast(int) raw_count;
    if count * stride > data.count - 8 return "";
    for i: 0..count - 1 {
        base := 8 + i * stride;
        kind, _ := read_symbol_big_endian(data, base, 4);
        if cast(int) kind != mach_cpu(cpu) continue;
        offset, _ := read_symbol_big_endian(data, base + 8, width);
        size, _ := read_symbol_big_endian(data, base + 8 + width, width);
        if offset < cast(u64) (8 + stride * count) || offset > cast(u64) data.count return "";
        if size > cast(u64) data.count - offset return "";
        return slice(data, cast(int) offset, cast(int) size);
    }
    return "";
}

mach_header_matches :: (data: string, cpu: CPU_Tag, file_type: int) -> bool {
    return data.count >= 32 && symbol_field(data, 0) == 0xfeedfacf &&
        symbol_field(data, 4) == mach_cpu(cpu) && symbol_field(data, 12) == file_type &&
        symbol_field(data, 20) <= data.count - 32;
}

read_mach_exports :: (generation: *Generator_State, data: string, symbols: *Name_Map) -> bool {
    if !mach_header_matches(data, generation.generator.options.cpu, 6) return false; // MH_DYLIB
    commands := slice(data, 32, symbol_field(data, 20));
    cursor := 0;
    table: string;
    for i: 0..symbol_field(data, 16) - 1 {
        if commands.count - cursor < 8 return false;
        size := symbol_field(commands, cursor + 4);
        if size < 8 || size % 8 != 0 || size > commands.count - cursor return false;
        command := slice(commands, cursor, size);
        kind := symbol_field(command, 0);
        if kind == 2 { // LC_SYMTAB
            if table || size != 24 return false;
            table = command;
        } else if kind == 0x19 { // LC_SEGMENT_64
            if size < 72 return false;
            start, _ := read_symbol_little_endian(command, 40, 8);
            length, _ := read_symbol_little_endian(command, 48, 8);
            if start > cast(u64) data.count || length > cast(u64) data.count - start return false;
        }
        cursor += size;
    }
    if cursor != commands.count || !table return false;
    count := symbol_field(table, 12);
    entries, ok := checked_byte_slice(data, symbol_field(table, 8), count * 16);
    names, names_ok := checked_byte_slice(data, symbol_field(table, 16), symbol_field(table, 20));
    if !ok || !names_ok return false;
    for i: 0..count - 1 {
        flags := entries[i * 16 + 4];
        // nlist_64: external N_SECT, N_ABS or N_INDR, not STAB or private.
        if flags != 0x0f && flags != 0x03 && flags != 0x0b continue;
        name := symbol_string(names, symbol_field(entries, i * 16));
        if !store_library_symbol(generation, symbols, name) return false;
    }
    return true;
}

// A short COFF import object carries the actual link name even for DATA,
// where the archive index advertises only the synthetic __imp_ pointer.
coff_member :: (body: string, cpu: CPU_Tag) -> bool, string {
    if body.count < 20 return false, "";
    if symbol_field(body, 0) != 0xffff0000 {
        return symbol_field(body, 0, 2) == coff_machine(cpu) && 20 + symbol_field(body, 2, 2) * 40 <= body.count, "";
    }
    if symbol_field(body, 6, 2) != coff_machine(cpu) return false, "";
    if symbol_field(body, 4, 2) >= 2 return body.count >= 56, ""; // BigObj
    if symbol_field(body, 12) != body.count - 20 return false, "";
    name := symbol_string(body, 20);
    if !name || !symbol_string(body, 21 + name.count) return false, "";
    return true, name;
}

// The second '/' member in a COFF archive is little endian, with one-based
// 16-bit indices into a separate member-offset vector. Check its references
// but publish only from the first (big endian) linker member.
validate_coff_index :: (body: string, members: [] Archive_Member) -> bool {
    if body.count < 8 return false;
    count := symbol_field(body, 0);
    base := 4 + count * 4;
    if base + 4 > body.count return false;
    for i: 0..count - 1 {
        member, found := find_archive_member(members, symbol_field(body, 4 + i * 4));
        if !found || member.kind != .MEMBER return false;
    }
    names := symbol_field(body, base);
    cursor := base + 4 + names * 2;
    if cursor > body.count return false;
    for i: 0..names - 1 {
        index := symbol_field(body, base + 4 + i * 2, 2);
        if !index || index > count return false;
        name := symbol_string(body, cursor);
        if !name return false;
        cursor += name.count + 1;
    }
    return cursor == body.count || (cursor + 1 == body.count && body[cursor] == 0);
}

// Darwin ar uses BSD #1/ names with the padded filename in the member.
darwin_member :: (name: string, body: string) -> string, string {
    if !begins_with(name, "#1/") return name, body;
    length := 0;
    for i: 3..name.count - 1 {
        if !is_digit(name[i]) return "", "";
        length = length * 10 + cast(int) name[i] - 48;
    }
    if !length || length > body.count return "", "";
    end := 0;
    while end < length && body[end] != 0 end += 1;
    return slice(body, 0, end), slice(body, length, body.count - length);
}

ranlib_field :: (body: string, offset: int, width: int) -> int {
    raw, ok := read_symbol_little_endian(body, offset, width);
    if !ok || raw > cast(u64) S64_MAX return -1;
    return cast(int) raw;
}

read_ranlib_symbols :: (generation: *Generator_State, body: string, members: [] Archive_Member, symbols: *Name_Map, wide: bool) -> bool {
    width := ifx wide then 8 else 4;
    size := ranlib_field(body, 0, width);
    if size < 0 || size > body.count - width * 2 || size % (2 * width) != 0 return false;
    names_size := ranlib_field(body, width + size, width);
    names, ok := checked_byte_slice(body, width * 2 + size, names_size);
    if !ok return false;
    for i: 0..size / (2 * width) - 1 {
        base := width + i * 2 * width;
        offset := ranlib_field(body, base + width, width);
        member, found := find_archive_member(members, offset);
        if !found || member.kind != .MEMBER return false;
        name := symbol_string(names, ranlib_field(body, base, width));
        if !store_library_symbol(generation, symbols, name) return false;
    }
    return true;
}

// Normalize before copying: the graph owns the start of the allocation,
// never an interior slice. A missing mangling still uses the source name.
take_foreign_symbol :: (generation: *Generator_State, value: CXString) -> string {
    defer clang_disposeString(value);
    name := to_string(clang_getCString(value));
    return copy_graph_string(generation, foreign_symbol_name(generation.generator.options.os, name));
}

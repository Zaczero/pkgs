// ELF32 and ELF64, in either byte order. No native struct overlays.
#scope_export

Elf :: struct {
    bytes: string;
    wide, big_endian: bool;
    file_type, machine, entry, flags: u64;
    program_offset, program_stride, program_count: u64;
    section_offset, section_stride, section_count, name_table: u64;
}
Elf_Program :: struct {
    kind, flags, offset, virtual_address, physical_address, file_size, memory_size, alignment: u64;
    data: string;
}
Elf_Section :: struct {
    name_offset, kind, flags, address, offset, size, link, info, alignment, entry_size: u64;
    data: string; // Empty for SHT_NOBITS and SHT_NULL; size is the header value.
}
Elf_Symbol :: struct { name_offset, value, size, info, other, section_index: u64; }
Elf_Relocation :: struct { offset, symbol_index, kind: u64; has_addend: bool; addend: s64; }

parse_elf :: (bytes: string) -> Elf, bool {
    e: Elf;
    if !fits(bytes, 0, 16) || word(bytes, 0, 4, true) != 0x7f454c46 return .{}, false;
    if bytes[4] != 1 && bytes[4] != 2 return .{}, false;
    if bytes[5] != 1 && bytes[5] != 2 return .{}, false;
    e.bytes = bytes;
    e.wide = bytes[4] == 2;
    big := bytes[5] == 2;
    e.big_endian = big;
    w := ifx e.wide then 8 else 4;
    tail := cast(u64)(24 + 3*w);
    if !fits(bytes, 0, tail+16) || bytes[6] != 1 || word(bytes, 20, 4, big) != 1 return .{}, false;
    ehsize := word(bytes, tail+4, 2, big);
    if ehsize < tail+16 || !fits(bytes, 0, ehsize) return .{}, false;
    e.file_type = word(bytes, 16, 2, big);
    e.machine = word(bytes, 18, 2, big);
    e.entry = word(bytes, 24, w, big);
    e.program_offset = word(bytes, 24+cast(u64)w, w, big);
    e.section_offset = word(bytes, 24+2*cast(u64)w, w, big);
    e.flags = word(bytes, tail, 4, big);
    e.program_stride = word(bytes, tail+6, 2, big);
    e.program_count = word(bytes, tail+8, 2, big);
    e.section_stride = word(bytes, tail+10, 2, big);
    e.section_count = word(bytes, tail+12, 2, big);
    e.name_table = word(bytes, tail+14, 2, big);
    section_min := cast(u64)(16+6*w);
    if (e.section_count == 0 && e.section_offset != 0) || e.name_table == 0xffff || e.program_count == 0xffff {
        // Extended numbering uses the otherwise unused fields of section zero.
        zero, ok := record(bytes, e.section_offset, e.section_stride, 1, 0, section_min);
        if !ok || e.section_offset == 0 || word(zero, 4, 4, big) != 0 return .{}, false;
        if e.section_count == 0 e.section_count = word(zero, cast(u64)(8+3*w), w, big);
        if e.name_table == 0xffff e.name_table = word(zero, cast(u64)(8+4*w), 4, big);
        if e.program_count == 0xffff e.program_count = word(zero, cast(u64)(12+4*w), 4, big);
    }
    if e.section_count != 0 && e.section_offset == 0 return .{}, false;
    if e.program_count != 0 && e.program_offset == 0 return .{}, false;
    if !table_fits(bytes, e.section_offset, e.section_stride, e.section_count, section_min) return .{}, false;
    if !table_fits(bytes, e.program_offset, e.program_stride, e.program_count, cast(u64)(8+6*w)) return .{}, false;
    if e.name_table != 0 && e.name_table >= e.section_count return .{}, false;
    return e, true;
}

elf_program :: (e: Elf, index: u64) -> Elf_Program, bool {
    p: Elf_Program;
    w := ifx e.wide then 8 else 4;
    b, ok := record(e.bytes, e.program_offset, e.program_stride, e.program_count, index, cast(u64)(8+6*w));
    if !ok return .{}, false;
    big := e.big_endian;
    p.kind = word(b, 0, 4, big);
    p.flags = word(b, ifx e.wide then 4 else 24, 4, big);
    p.offset = word(b, cast(u64)w, w, big);
    p.virtual_address = word(b, cast(u64)(2*w), w, big);
    p.physical_address = word(b, cast(u64)(3*w), w, big);
    p.file_size = word(b, cast(u64)(4*w), w, big);
    p.memory_size = word(b, cast(u64)(5*w), w, big);
    p.alignment = word(b, ifx e.wide then 48 else 28, w, big);
    p.data, ok = view(e.bytes, p.offset, p.file_size);
    return p, ok;
}

elf_section :: (e: Elf, index: u64) -> Elf_Section, bool {
    s: Elf_Section;
    w := ifx e.wide then 8 else 4;
    b, ok := record(e.bytes, e.section_offset, e.section_stride, e.section_count, index, cast(u64)(16+6*w));
    if !ok return .{}, false;
    big := e.big_endian;
    s.name_offset = word(b, 0, 4, big);
    s.kind = word(b, 4, 4, big);
    s.flags = word(b, 8, w, big);
    s.address = word(b, cast(u64)(8+w), w, big);
    s.offset = word(b, cast(u64)(8+2*w), w, big);
    s.size = word(b, cast(u64)(8+3*w), w, big);
    s.link = word(b, cast(u64)(8+4*w), 4, big);
    s.info = word(b, cast(u64)(12+4*w), 4, big);
    s.alignment = word(b, cast(u64)(16+4*w), w, big);
    s.entry_size = word(b, cast(u64)(16+5*w), w, big);
    if s.kind != 8 && s.kind != 0 s.data, ok = view(e.bytes, s.offset, s.size);
    return s, ok;
}

// Pass e.name_table for section names or the symbol table's link for symbol names.
elf_string :: (e: Elf, table_index: u64, offset: u64) -> string, bool {
    s, ok := elf_section(e, table_index);
    if !ok || s.kind != 3 return "", false;
    return name_at(s.data, offset);
}

elf_symbol :: (e: Elf, table: Elf_Section, index: u64) -> Elf_Symbol, bool {
    s: Elf_Symbol;
    if table.kind != 2 && table.kind != 11 return .{}, false;
    b, ok := elf_entry(table, index, ifx e.wide then 24 else 16);
    if !ok return .{}, false;
    big := e.big_endian;
    s.name_offset = word(b, 0, 4, big);
    w := ifx e.wide then 8 else 4;
    s.value = word(b, cast(u64)w, w, big);
    s.size = word(b, cast(u64)(2*w), w, big);
    tail: u64 = ifx e.wide then 4 else 12;
    s.info = word(b, tail, 1);
    s.other = word(b, tail+1, 1);
    s.section_index = word(b, tail+2, 2, big);
    return s, true;
}

elf_relocation :: (e: Elf, table: Elf_Section, index: u64) -> Elf_Relocation, bool {
    r: Elf_Relocation;
    if table.kind != 4 && table.kind != 9 return .{}, false;
    r.has_addend = table.kind == 4;
    w := ifx e.wide then 8 else 4;
    fields := ifx r.has_addend then 3 else 2;
    b, ok := elf_entry(table, index, cast(u64)(fields*w));
    if !ok return .{}, false;
    r.offset = word(b, 0, w, e.big_endian);
    info := word(b, cast(u64)w, w, e.big_endian);
    if e.wide { r.symbol_index = info >> 32; r.kind = info & 0xffffffff; }
    else { r.symbol_index = info >> 8; r.kind = info & 255; }
    if r.has_addend {
        bits := word(b, cast(u64)(2*w), w, e.big_endian);
        r.addend = cast,no_check(s64) bits;
        if !e.wide && bits >= 0x80000000 r.addend -= 0x100000000;
    }
    return r, true;
}

#scope_file
elf_entry :: (table: Elf_Section, index: u64, minimum: u64) -> string, bool {
    if table.entry_size < minimum || table.size % table.entry_size != 0 return "", false;
    return record(table.data, 0, table.entry_size, table.size / table.entry_size, index, minimum);
}

#scope_export
#if OS != .WASM {
    // On success the caller owns result.bytes. Free it with the same allocator
    // only after the last section, name or symbol view has been consumed.
    parse_elf_file :: (path: string, allocator := context.allocator) -> Elf, bool {
        File :: #import "File";
        Basic :: #import "Basic";
        bytes, ok := File.read_entire_file(path, log_errors = false, allocator = allocator);
        if !ok return .{}, false;
        e, parsed := parse_elf(bytes);
        if !parsed && bytes.data Basic.free(bytes.data, allocator);
        return e, parsed;
    }
}

// A PE image embeds the same COFF file and section headers as a plain object.
#scope_export

Coff :: struct {
    bytes, dos_header, optional_header, directories, strings: string;
    is_pe, wide: bool;
    pe_offset, machine, timestamp, characteristics: u64;
    section_offset, section_count, symbol_offset, symbol_count: u64;
    entry_rva, image_base, header_size, image_size, subsystem: u64;
    section_alignment, file_alignment, dll_characteristics: u64;
}
Coff_Section :: struct { name, data: string; virtual_size, rva, raw_size, offset, characteristics: u64; }
Coff_Symbol :: struct { name: string; value: u64; section_number: s64; kind, storage_class, aux_count: u64; }
Pe_Directory :: struct { rva, size: u64; }
Pe_Import :: struct { library: string; lookup_rva, iat_rva: u64; }
Pe_Import_Symbol :: struct { by_ordinal: bool; ordinal, hint: u64; name: string; }
Pe_Exports :: struct { directory: Pe_Directory; library, addresses, names, ordinals: string; ordinal_base: u64; }
Pe_Export :: struct { ordinal, rva: u64; forwarder: string; }

parse_pe :: (bytes: string) -> Coff, bool {
    if !fits(bytes, 0, 64) || word(bytes, 0, 2) != 0x5a4d return .{}, false;
    offset := word(bytes, 60, 4);
    if offset < 64 || !fits(bytes, offset, 4) || word(bytes, offset, 4) != 0x4550 return .{}, false;
    return coff_header(bytes, offset+4, true);
}

// Standard COFF objects, not archives, import library members or BigObj.
parse_coff :: (bytes: string) -> Coff, bool {
    // COFF has no magic of its own. Do not mistake a DOS stub for an object
    // whose machine field is 0x5a4d and whose section table happens to fit.
    if fits(bytes, 0, 2) && word(bytes, 0, 2) == 0x5a4d return .{}, false;
    return coff_header(bytes, 0, false);
}

is_coff :: (bytes: string) -> bool {
    _, ok := parse_coff(bytes);
    return ok;
}

coff_section :: (c: Coff, index: u64) -> Coff_Section, bool {
    s: Coff_Section;
    b, ok := record(c.bytes, c.section_offset, 40, c.section_count, index, 40);
    if !ok return .{}, false;
    s.name = fixed_name(b, 0, 8);
    if !c.is_pe && s.name.count > 1 && s.name[0] == 47 {
        off: u64;
        for i: 1..s.name.count-1 {
            digit := s.name[i];
            if digit < 48 || digit > 57 return .{}, false;
            off = off*10 + cast(u64)(digit-48);
        }
        if off < 4 return .{}, false;
        s.name, ok = name_at(c.strings, off);
        if !ok return .{}, false;
    }
    s.virtual_size = word(b, 8, 4);
    s.rva = word(b, 12, 4);
    s.raw_size = word(b, 16, 4);
    s.offset = word(b, 20, 4);
    s.characteristics = word(b, 36, 4);
    if s.offset == 0 && s.raw_size != 0 {
        if (s.characteristics & 0x80) == 0 return .{}, false;
    } else s.data, ok = view(c.bytes, s.offset, s.raw_size);
    return s, ok;
}

// Index includes auxiliary records. Advance by 1 + aux_count after a primary.
coff_symbol :: (c: Coff, index: u64) -> Coff_Symbol, bool {
    s: Coff_Symbol;
    b, ok := record(c.bytes, c.symbol_offset, 18, c.symbol_count, index, 18);
    if !ok return .{}, false;
    if word(b, 0, 4) != 0 s.name = fixed_name(b, 0, 8);
    else {
        off := word(b, 4, 4);
        if off < 4 return .{}, false;
        s.name, ok = name_at(c.strings, off);
        if !ok return .{}, false;
    }
    s.value = word(b, 8, 4);
    s.section_number = cast(s64)word(b, 12, 2);
    if s.section_number >= 32768 s.section_number -= 65536;
    s.kind = word(b, 14, 2);
    s.storage_class = word(b, 16, 1);
    s.aux_count = word(b, 17, 1);
    if s.aux_count >= c.symbol_count-index return .{}, false;
    return s, true;
}

pe_directory :: (c: Coff, index: u64) -> Pe_Directory, bool {
    b, ok := record(c.directories, 0, 8, cast(u64)c.directories.count / 8, index, 8);
    if !ok return .{}, false;
    return Pe_Directory.{word(b, 0, 4), word(b, 4, 4)}, true;
}

// Borrow the contiguous file-backed suffix starting at an RVA. Never read a
// virtual zero-fill tail or cross a section boundary while resolving a string.
pe_rva :: (c: Coff, rva: u64) -> string, bool {
    if !c.is_pe return "", false;
    if rva < c.header_size return view(c.bytes, rva, c.header_size-rva);
    for i: 0..cast(int)c.section_count-1 {
        s, ok := coff_section(c, cast(u64)i);
        if !ok return "", false;
        if rva < s.rva continue;
        delta := rva - s.rva;
        if delta < cast(u64)s.data.count return view(s.data, delta, cast(u64)s.data.count-delta);
    }
    return "", false;
}

// Lookup tables are returned without their all-zero terminator.
pe_imports :: (c: Coff) -> string, bool {
    if !c.is_pe return "", false;
    d, ok := pe_directory(c, 1);
    if !ok || (d.rva == 0 && d.size == 0) return "", true;
    if d.rva == 0 return "", false;
    b, mapped := pe_span(c, d.rva, d.size);
    if !mapped return "", false;
    cursor: u64;
    while fits(b, cursor, 20) {
        if word(b, cursor, 8) == 0 && word(b, cursor+8, 8) == 0 && word(b, cursor+16, 4) == 0 return view(b, 0, cursor);
        cursor += 20;
    }
    return "", false;
}

pe_import :: (c: Coff, descriptors: string, index: u64) -> Pe_Import, bool {
    imp: Pe_Import;
    b, ok := record(descriptors, 0, 20, cast(u64)descriptors.count/20, index, 20);
    if !ok return .{}, false;
    name := word(b, 12, 4);
    imp.iat_rva = word(b, 16, 4);
    imp.lookup_rva = word(b, 0, 4);
    if imp.lookup_rva == 0 imp.lookup_rva = imp.iat_rva;
    if imp.iat_rva == 0 || name == 0 return .{}, false;
    imp.library, ok = pe_name(c, name);
    return imp, ok;
}

pe_import_lookup :: (c: Coff, imp: Pe_Import) -> string, bool {
    b, ok := pe_rva(c, imp.lookup_rva);
    if !ok return "", false;
    w := ifx c.wide then 8 else 4;
    cursor: u64;
    while fits(b, cursor, cast(u64)w) {
        if word(b, cursor, w) == 0 return view(b, 0, cursor);
        cursor += cast(u64)w;
    }
    return "", false;
}

pe_import_symbol :: (c: Coff, lookup: string, index: u64) -> Pe_Import_Symbol, bool {
    s: Pe_Import_Symbol;
    w := ifx c.wide then 8 else 4;
    b, ok := record(lookup, 0, cast(u64)w, cast(u64)lookup.count/cast(u64)w, index, cast(u64)w);
    if !ok return .{}, false;
    value := word(b, 0, w);
    flag: u64 = ifx c.wide then 0x8000000000000000 else 0x80000000;
    if (value & flag) != 0 {
        s.by_ordinal = true;
        s.ordinal = value & 65535;
        return s, value == flag + s.ordinal;
    }
    if value == 0 || value > 0x7fffffff return .{}, false;
    entry, mapped := pe_rva(c, value);
    if !mapped || !fits(entry, 0, 3) return .{}, false;
    s.hint = word(entry, 0, 2);
    s.name, ok = name_at(entry, 2);
    return s, ok;
}

pe_exports :: (c: Coff) -> Pe_Exports, bool {
    e: Pe_Exports;
    if !c.is_pe return .{}, false;
    d, ok := pe_directory(c, 0);
    if !ok || (d.rva == 0 && d.size == 0) return e, true;
    if d.rva == 0 return .{}, false;
    b, mapped := pe_span(c, d.rva, d.size);
    if !mapped || !fits(b, 0, 40) return .{}, false;
    e.directory = d;
    e.ordinal_base = word(b, 16, 4);
    e.library, ok = pe_name(c, word(b, 12, 4));
    if !ok return .{}, false;
    functions := word(b, 20, 4);
    names := word(b, 24, 4);
    e.addresses, ok = pe_span(c, word(b, 28, 4), functions*4);
    if !ok return .{}, false;
    e.names, ok = pe_span(c, word(b, 32, 4), names*4);
    if !ok return .{}, false;
    e.ordinals, ok = pe_span(c, word(b, 36, 4), names*2);
    return e, ok;
}

// Unnamed exports are also available: iterate addresses.count / 4 slots.
// A zero RVA is an unused ordinal. A forwarder is text, never an address.
pe_export :: (c: Coff, e: Pe_Exports, index: u64) -> Pe_Export, bool {
    s: Pe_Export;
    b, ok := record(e.addresses, 0, 4, cast(u64)e.addresses.count/4, index, 4);
    if !ok return .{}, false;
    s.ordinal = e.ordinal_base + index;
    s.rva = word(b, 0, 4);
    if s.rva >= e.directory.rva && s.rva-e.directory.rva < e.directory.size {
        text, mapped := pe_span(c, s.rva, e.directory.size-(s.rva-e.directory.rva));
        if !mapped return .{}, false;
        s.forwarder, ok = name_at(text, 0);
    }
    return s, ok;
}

pe_export_name :: (c: Coff, e: Pe_Exports, index: u64) -> string, u64, bool {
    count := cast(u64)e.names.count/4;
    b, ok := record(e.names, 0, 4, count, index, 4);
    ord, found := record(e.ordinals, 0, 2, count, index, 2);
    if !ok || !found return "", 0, false;
    slot := word(ord, 0, 2);
    if slot >= cast(u64)e.addresses.count/4 return "", 0, false;
    name, valid := pe_name(c, word(b, 0, 4));
    return name, slot, valid;
}

#scope_file
coff_header :: (bytes: string, offset: u64, is_pe: bool) -> Coff, bool {
    c: Coff;
    if !fits(bytes, offset, 20) return .{}, false;
    c.bytes = bytes;
    c.is_pe = is_pe;
    c.machine = word(bytes, offset, 2);
    if c.machine == 0 return .{}, false;
    c.section_count = word(bytes, offset+2, 2);
    c.timestamp = word(bytes, offset+4, 4);
    c.symbol_offset = word(bytes, offset+8, 4);
    c.symbol_count = word(bytes, offset+12, 4);
    optional_size := word(bytes, offset+16, 2);
    c.characteristics = word(bytes, offset+18, 2);
    opt, ok := view(bytes, offset+20, optional_size);
    if !ok return .{}, false;
    c.optional_header = opt;
    c.section_offset = offset+20+optional_size;
    if !table_fits(bytes, c.section_offset, 40, c.section_count, 40) return .{}, false;
    if c.symbol_offset == 0 && c.symbol_count != 0 return .{}, false;
    if c.symbol_offset != 0 {
        if !table_fits(bytes, c.symbol_offset, 18, c.symbol_count, 18) return .{}, false;
        start := c.symbol_offset+18*c.symbol_count;
        if !fits(bytes, start, 4) return .{}, false;
        size := word(bytes, start, 4);
        if size < 4 return .{}, false;
        c.strings, ok = view(bytes, start, size);
        if !ok return .{}, false;
    }
    if is_pe {
        c.pe_offset = offset-4;
        c.dos_header, ok = view(bytes, 0, 64);
        if !ok return .{}, false;
        if !fits(opt, 0, 2) return .{}, false;
        magic := word(opt, 0, 2);
        if magic != 0x10b && magic != 0x20b return .{}, false;
        c.wide = magic == 0x20b;
        dirs: u64 = ifx c.wide then 112 else 96;
        if !fits(opt, 0, dirs) return .{}, false;
        c.entry_rva = word(opt, 16, 4);
        if c.wide c.image_base = word(opt, 24, 8); else c.image_base = word(opt, 28, 4);
        c.image_size = word(opt, 56, 4);
        c.header_size = word(opt, 60, 4);
        if c.header_size < c.section_offset+40*c.section_count || !fits(bytes, 0, c.header_size) return .{}, false;
        c.section_alignment = word(opt, 32, 4);
        c.file_alignment = word(opt, 36, 4);
        c.subsystem = word(opt, 68, 2);
        c.dll_characteristics = word(opt, 70, 2);
        c.directories, ok = view(opt, dirs, 8*word(opt, dirs-4, 4));
        if !ok return .{}, false;
    }
    return c, true;
}

pe_span :: (c: Coff, rva: u64, size: u64) -> string, bool {
    if size == 0 return "", true;
    if rva == 0 return "", false;
    b, ok := pe_rva(c, rva);
    if !ok return "", false;
    return view(b, 0, size);
}
pe_name :: (c: Coff, rva: u64) -> string, bool {
    if rva == 0 return "", false;
    b, ok := pe_rva(c, rva);
    if !ok return "", false;
    return name_at(b, 0);
}

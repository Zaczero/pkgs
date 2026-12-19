// Thin images and universal containers use independent byte order and widths.
#scope_export

Mach_Image :: struct {
    bytes, commands: string;
    wide, big_endian: bool;
    cpu, subtype, file_type, command_count, flags: u64;
}
Mach_Command :: struct { kind: u64; bytes: string; }
Mach_Segment :: struct {
    name, data, sections: string;
    address, memory_size, offset, file_size, max_protection, initial_protection, flags, section_count: u64;
}
Mach_Section :: struct { name, segment_name, data: string; address, size, offset, alignment, flags: u64; }
Mach_Fat :: struct { bytes: string; wide, big_endian: bool; arch_count: u64; }
Mach_Arch :: struct { cpu, subtype, offset, size, alignment: u64; data: string; }

parse_macho :: (bytes: string) -> Mach_Image, bool {
    m: Mach_Image;
    if !fits(bytes, 0, 28) return .{}, false;
    magic := word(bytes, 0, 4, true);
    m.big_endian = magic == 0xfeedface || magic == 0xfeedfacf;
    if !m.big_endian && magic != 0xcefaedfe && magic != 0xcffaedfe return .{}, false;
    m.wide = magic == 0xfeedfacf || magic == 0xcffaedfe;
    big := m.big_endian;
    m.bytes = bytes;
    m.cpu = word(bytes, 4, 4, big);
    m.subtype = word(bytes, 8, 4, big);
    m.file_type = word(bytes, 12, 4, big);
    m.command_count = word(bytes, 16, 4, big);
    size := word(bytes, 20, 4, big);
    m.flags = word(bytes, 24, 4, big);
    cmds, ok := view(bytes, ifx m.wide then 32 else 28, size);
    if !ok || m.command_count > size / 8 return .{}, false;
    m.commands = cmds;
    cursor: u64;
    for 0..cast(int)m.command_count-1 {
        c, valid := macho_command(m, cursor);
        if !valid return .{}, false;
        cursor += cast(u64)c.bytes.count;
    }
    if cursor != size return .{}, false;
    return m, true;
}

// Start cursor at zero; advance by the returned command's byte count.
macho_command :: (m: Mach_Image, cursor: u64) -> Mach_Command, bool {
    if !fits(m.commands, cursor, 8) return .{}, false;
    size := word(m.commands, cursor+4, 4, m.big_endian);
    alignment: u64 = ifx m.wide then 8 else 4;
    if size < 8 || size % alignment != 0 return .{}, false;
    bytes, ok := view(m.commands, cursor, size);
    if !ok return .{}, false;
    return Mach_Command.{word(bytes, 0, 4, m.big_endian), bytes}, true;
}

macho_segment :: (m: Mach_Image, c: Mach_Command) -> Mach_Segment, bool {
    s: Mach_Segment;
    segment_kind: u64 = ifx m.wide then 0x19 else 1;
    if c.kind != segment_kind return .{}, false;
    w := ifx m.wide then 8 else 4;
    tail := cast(u64)(24+4*w);
    b := c.bytes;
    if !fits(b, 0, tail+16) return .{}, false;
    big := m.big_endian;
    s.name = fixed_name(b, 8, 16);
    s.address = word(b, 24, w, big);
    s.memory_size = word(b, cast(u64)(24+w), w, big);
    s.offset = word(b, cast(u64)(24+2*w), w, big);
    s.file_size = word(b, cast(u64)(24+3*w), w, big);
    s.max_protection = word(b, tail, 4, big);
    s.initial_protection = word(b, tail+4, 4, big);
    s.section_count = word(b, tail+8, 4, big);
    s.flags = word(b, tail+12, 4, big);
    data, ok := view(m.bytes, s.offset, s.file_size);
    if !ok return .{}, false;
    s.data = data;
    stride: u64 = ifx m.wide then 80 else 68;
    s.sections, ok = view(b, tail+16, stride*s.section_count);
    return s, ok;
}

macho_section :: (m: Mach_Image, seg: Mach_Segment, index: u64) -> Mach_Section, bool {
    s: Mach_Section;
    stride: u64 = ifx m.wide then 80 else 68;
    b, ok := record(seg.sections, 0, stride, seg.section_count, index, stride);
    if !ok return .{}, false;
    w := ifx m.wide then 8 else 4;
    tail := cast(u64)(32+2*w);
    big := m.big_endian;
    s.name = fixed_name(b, 0, 16);
    s.segment_name = fixed_name(b, 16, 16);
    s.address = word(b, 32, w, big);
    s.size = word(b, cast(u64)(32+w), w, big);
    s.offset = word(b, tail, 4, big);
    s.alignment = word(b, tail+4, 4, big);
    s.flags = word(b, tail+16, 4, big);
    kind := s.flags & 255;
    if kind != 1 && kind != 12 && kind != 18 s.data, ok = view(m.bytes, s.offset, s.size);
    return s, ok;
}

parse_macho_fat :: (bytes: string) -> Mach_Fat, bool {
    f: Mach_Fat;
    if !fits(bytes, 0, 8) return .{}, false;
    magic := word(bytes, 0, 4, true);
    f.big_endian = magic == 0xcafebabe || magic == 0xcafebabf;
    if !f.big_endian && magic != 0xbebafeca && magic != 0xbfbafeca return .{}, false;
    f.bytes = bytes;
    f.wide = magic == 0xcafebabf || magic == 0xbfbafeca;
    f.arch_count = word(bytes, 4, 4, f.big_endian);
    if !table_fits(bytes, 8, ifx f.wide then 32 else 20, f.arch_count, 20) return .{}, false;
    return f, true;
}

// A universal member can be a thin Mach image or an archive; don't assume which.
macho_arch :: (f: Mach_Fat, index: u64) -> Mach_Arch, bool {
    a: Mach_Arch;
    stride: u64 = ifx f.wide then 32 else 20;
    b, ok := record(f.bytes, 8, stride, f.arch_count, index, stride);
    if !ok return .{}, false;
    w := ifx f.wide then 8 else 4;
    big := f.big_endian;
    a.cpu = word(b, 0, 4, big);
    a.subtype = word(b, 4, 4, big);
    a.offset = word(b, 8, w, big);
    a.size = word(b, cast(u64)(8+w), w, big);
    a.alignment = word(b, cast(u64)(8+2*w), 4, big);
    a.data, ok = view(f.bytes, a.offset, a.size);
    return a, ok;
}

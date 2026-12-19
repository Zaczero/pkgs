//! Read actual file bytes through the installed module API; never overlay host structs.
#![cfg(target_os = "linux")]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use jai_test_support::TestRoot;

use super::checked as run;

struct Fixture(TestRoot);
impl Fixture {
    fn new(name: &str) -> Self {
        Self(TestRoot::new(name))
    }
    fn jai(&self, args: &[&str]) {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cli = PathBuf::from(env!("CARGO_BIN_EXE_jai"));
        run(Command::new(cli)
            .args(args)
            .args(["-quiet", "-j", "1"])
            .current_dir(&self.0)
            .env("JAI_MODULES_DIR", repo.join("modules")));
    }
    fn portable(&self, inputs: &[(&str, &[u8])], body: &str) {
        let mut src = String::from("#import \"executable_formats\";\n");
        for (name, data) in inputs {
            write!(src, "{name} :: \"").unwrap();
            for b in *data {
                write!(src, "\\x{b:02x}").unwrap();
            }
            src.push_str("\";\n");
        }
        src.push_str(body);
        src.push_str(
            r#"
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
#program_export "exercise"
exercise :: () -> s32 #c_call { local: #Context; push_context local {return probe();} }
"#,
        );
        fs::write(self.0.join("main.jai"), src).unwrap();
        self.jai(&["run", "main.jai"]);
        self.jai(&["check", "main.jai", "-target", "linux-arm64"]);
        self.jai(&["build", "main.jai", "-target", "wasm64", "-o", "image.wasm"]);
        let host = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../jai_driver_test_support/tests/wasm_host/env.wat");
        let out = run(Command::new("wasmtime")
            .args(["run", "--preload"])
            .arg(format!("env={}", host.display()))
            .args(["--invoke", "exercise", "image.wasm"])
            .current_dir(&self.0));
        assert_eq!(out.stdout, b"0\n");
    }
}

fn le(b: &mut [u8], at: usize, n: usize, value: u64) {
    b[at..at + n].copy_from_slice(&value.to_le_bytes()[..n]);
}
fn be(b: &mut [u8], at: usize, n: usize, value: u64) {
    b[at..at + n].copy_from_slice(&value.to_be_bytes()[8 - n..]);
}

#[test]
fn elf_file_segments_sections_symbols_and_relocations() {
    let f = Fixture::new("compiled-elf");
    fs::write(
        f.0.join("sample.c"),
        "int format_marker = 37; int main(void) {return format_marker;}\n",
    )
    .unwrap();
    run(Command::new("cc")
        .args(["sample.c", "-Wl,--emit-relocs", "-o", "sample"])
        .current_dir(&f.0));
    fs::write(f.0.join("reader.jai"), r#"
#import "Basic";
#import "executable_formats";
main :: () -> s32 {
    e, ok := parse_elf_file("sample");
    if !ok || !e.wide || e.entry == 0 return 1;
    defer free(e.bytes);
    mapped := false;
    for i: 0..cast(int)e.program_count-1 {
        p, valid := elf_program(e, cast(u64)i);
        if !valid return 2;
        if p.kind == 1 && e.entry >= p.virtual_address && e.entry-p.virtual_address < p.file_size mapped = true;
    }
    text, marker, relocation := false, false, false;
    for i: 0..cast(int)e.section_count-1 {
        s, valid := elf_section(e, cast(u64)i);
        if !valid return 3;
        name, named := elf_string(e, e.name_table, s.name_offset);
        if !named return 4;
        if name == ".text" text = s.data.count > 0 && s.data.data == e.bytes.data+cast(int)s.offset;
        if s.kind == 2 {
            for j: 0..cast(int)(s.size/s.entry_size)-1 {
                sym, found := elf_symbol(e,s,cast(u64)j);
                if !found return 5;
                sym_name, valid_name := elf_string(e,s.link,sym.name_offset);
                if !valid_name return 6;
                if sym_name == "format_marker" marker = sym.size == 4 && sym.value != 0;
            }
        }
        if (s.kind == 4 || s.kind == 9) && s.size > 0 {
            r, present := elf_relocation(e,s,0);
            if !present return 7;
            if r.kind != 0 relocation = true;
        }
    }
    if !mapped || !text || !marker || !relocation return 8;
    return 0;
}
"#).unwrap();
    f.jai(&["run", "reader.jai"]);
}

#[test]
fn elf32_big_endian_extended_section_count_and_signed_rela() {
    let mut b = [0; 144];
    b[..7].copy_from_slice(b"\x7fELF\x01\x02\x01");
    for (offset, width, value) in [
        (16, 2, 1),
        (18, 2, 20),
        (20, 4, 1),
        (32, 4, 52),
        (40, 2, 52),
        (46, 2, 40),
        (72, 4, 2), // section 0 holds the extended section count
        (96, 4, 4),
        (108, 4, 132),
        (112, 4, 12),
        (128, 4, 12),
        (132, 4, 0x1000),
        (136, 4, 0x123405),
        (140, 4, 0xFFFF_FFFE),
    ] {
        be(&mut b, offset, width, value);
    }
    Fixture::new("elf32").portable(&[("IMAGE", &b), ("SHORT", &b[..100])], r#"
probe :: () -> s32 {
    e, ok := parse_elf(IMAGE);
    if !ok || e.wide || !e.big_endian || e.section_count != 2 return 1;
    s, valid := elf_section(e, 1);
    if !valid || s.data.data != IMAGE.data+132 return 2;
    r, found := elf_relocation(e,s,0);
    if !found || r.offset != 0x1000 || r.kind != 5 || r.symbol_index != 0x1234 || r.addend != -2 return 3;
    r, found = elf_relocation(e,s,1);
    if found return 4;
    e, ok = parse_elf(SHORT);
    if ok return 5;
    return 0;
}
"#);
}

#[test]
fn coff_object_section_and_long_symbol_name() {
    let mut b = [0; 96];
    for (offset, width, value) in [
        (0, 2, 0x8664),
        (2, 2, 1),
        (8, 4, 62),
        (12, 4, 1),
        (36, 4, 2),
        (40, 4, 60),
        (56, 4, 0x20),
        (66, 4, 4),
        (70, 4, 0x41),
        (74, 2, 1),
        (78, 1, 2),
        (80, 4, 16),
    ] {
        le(&mut b, offset, width, value);
    }
    b[20..25].copy_from_slice(b".text");
    b[60..62].copy_from_slice(b"AB");
    b[84..95].copy_from_slice(b"long_symbol");
    Fixture::new("coff").portable(
        &[("OBJ", &b), ("SHORT", &b[..90])],
        r#"
probe :: () -> s32 {
    c, ok := parse_coff(OBJ);
    if !ok || c.is_pe || c.machine != 0x8664 || !is_coff(OBJ) return 1;
    s, found := coff_section(c,0);
    if !found || s.name != ".text" || s.data != "AB" || s.data.data != OBJ.data+60 return 2;
    sym, valid := coff_symbol(c,0);
    if !valid || sym.name != "long_symbol" || sym.value != 65 || sym.section_number != 1 return 3;
    sym, valid = coff_symbol(c,1);
    if valid return 4;
    c, ok = parse_coff(SHORT);
    if ok return 5;
    return 0;
}
"#,
    );
}

fn pe_image(wide: bool) -> Vec<u8> {
    let mut b = vec![0; 768];
    let (machine, magic, base, dirs, w) = if wide {
        (0x8664, 0x20B, 0x140000000, 112, 8)
    } else {
        (0x14C, 0x10B, 0x400000, 96, 4)
    };
    b[..2].copy_from_slice(b"MZ");
    b[64..66].copy_from_slice(b"PE");
    let opt = 88;
    let sec = opt + dirs + 16;
    for (at, n, value) in [
        (60, 4, 64),
        (68, 2, machine),
        (70, 2, 1),
        (84, 2, (dirs + 16) as u64),
        (opt, 2, magic),
        (opt + 16, 4, 0x1100),
        (opt + if wide { 24 } else { 28 }, w, base),
        (opt + 56, 4, 8192),
        (opt + 60, 4, 512),
        (opt + dirs - 4, 4, 2),
        (opt + dirs, 4, 0x1000),
        (opt + dirs + 4, 4, 96),
        (opt + dirs + 8, 4, 0x1080),
        (opt + dirs + 12, 4, 40),
        (sec + 8, 4, 512),
        (sec + 12, 4, 0x1000),
        (sec + 16, 4, 256),
        (sec + 20, 4, 512),
        (524, 4, 0x1068),
        (528, 4, 8),
        (532, 4, 2),
        (536, 4, 1),
        (540, 4, 0x1030),
        (544, 4, 0x1038),
        (548, 4, 0x103C),
        (560, 4, 0x1100),
        (564, 4, 0x1048),
        (568, 4, 0x1058),
        (572, 2, 1),
        (640, 4, 0x10B0),
        (652, 4, 0x10D0),
        (656, 4, 0x10F0),
        (688, w, 0x10E0),
        (688 + w, w, (1 << (8 * w - 1)) + 23),
        (736, 2, 31),
    ] {
        le(&mut b, at, n, value);
    }
    for (at, text) in [
        (sec, ".rdata"),
        (584, "other.Func"),
        (600, "named"),
        (616, "mine.dll"),
        (720, "lib.dll"),
        (738, "read"),
    ] {
        b[at..at + text.len()].copy_from_slice(text.as_bytes());
    }
    b
}

#[test]
fn pe32_and_plus_directories_use_file_backed_rvas() {
    let b = pe_image(true);
    let mut bad = b.clone();
    le(&mut bad, 88 + 112 + 12, 4, 20); // omit descriptor terminator
    let mut bad_name = b.clone();
    le(&mut bad_name, 652, 4, 0x10FF);
    bad_name[767] = b'X';
    Fixture::new("pe").portable(
        &[
            ("PLUS", &b),
            ("PE32", &pe_image(false)),
            ("SHORT", &b[..100]),
            ("BAD", &bad),
            ("BAD_NAME", &bad_name),
        ],
        r#"
check_image :: (bytes: string, wide: bool) -> s32 {
    c, ok := parse_pe(bytes);
    if !ok || !c.is_pe || c.wide != wide || c.pe_offset != 64 || c.entry_rva != 0x1100 return 1;
    if c.image_base != (ifx wide then 0x140000000 else 0x400000) return 2;
    ds, valid := pe_imports(c);
    if !valid || ds.count != 20 return 3;
    imp, got := pe_import(c,ds,0);
    if !got || imp.library != "lib.dll" || imp.iat_rva != 0x10f0 return 4;
    lookup, found := pe_import_lookup(c,imp);
    if !found return 5;
    sym, good := pe_import_symbol(c,lookup,0);
    if !good || sym.by_ordinal || sym.name != "read" || sym.hint != 31 return 6;
    sym, good = pe_import_symbol(c,lookup,1);
    if !good || !sym.by_ordinal || sym.ordinal != 23 return 7;
    ex, valid_ex := pe_exports(c);
    if !valid_ex || ex.library != "mine.dll" return 8;
    name, slot, named := pe_export_name(c,ex,0);
    if !named || name != "named" || slot != 1 return 9;
    target, valid_target := pe_export(c,ex,slot);
    if !valid_target || target.ordinal != 9 || target.forwarder != "other.Func" return 10;
    target, valid_target = pe_export(c,ex,0);
    if !valid_target || target.rva != 0x1100 || target.forwarder.count != 0 return 11;
    tail, mapped := pe_rva(c,0x1100);
    if mapped return 12;
    return 0;
}
probe :: () -> s32 {
    if is_coff(PLUS) return 47;
    rc := check_image(PLUS,true); if rc != 0 return rc;
    rc = check_image(PE32,false); if rc != 0 return 20+rc;
    c, ok := parse_pe(SHORT); if ok return 41;
    c, ok = parse_pe(BAD); if !ok return 42;
    ds, valid := pe_imports(c); if valid return 43;
    c, ok = parse_pe(BAD_NAME); if !ok return 44;
    ds, valid = pe_imports(c); if !valid return 45;
    imp, found := pe_import(c,ds,0); if found return 46;
    return 0;
}
"#,
    );
}

#[test]
fn macho_segments_and_universal_members() {
    let mut thin = [0; 188];
    for (at, n, v) in [
        (0, 4, 0xFEEDFACF),
        (4, 4, 0x0100000C),
        (12, 4, 2),
        (16, 4, 1),
        (20, 4, 152),
        (32, 4, 0x19),
        (36, 4, 152),
        (56, 8, 0x1_0000_0000),
        (64, 8, 4),
        (72, 8, 184),
        (80, 8, 4),
        (96, 4, 1),
        (136, 8, 0x1_0000_0000),
        (144, 8, 4),
        (152, 4, 184),
    ] {
        le(&mut thin, at, n, v);
    }
    for (at, text) in [
        (40, "__TEXT"),
        (104, "__text"),
        (120, "__TEXT"),
        (184, "data"),
    ] {
        thin[at..at + text.len()].copy_from_slice(text.as_bytes());
    }
    let mut fat = vec![0; 64 + thin.len()];
    fat[64..].copy_from_slice(&thin);
    for (at, n, v) in [
        (0, 4, 0xCAFEBABF),
        (4, 4, 1),
        (8, 4, 0x0100000C),
        (16, 8, 64),
        (24, 8, 188),
        (32, 4, 6),
    ] {
        be(&mut fat, at, n, v);
    }
    let mut thin32 = [0; 84];
    for (at, v) in [
        (0, 0xFEEDFACE),
        (4, 18),
        (12, 1),
        (16, 1),
        (20, 56),
        (28, 1),
        (32, 56),
        (52, 0x1234),
    ] {
        be(&mut thin32, at, 4, v);
    }
    let mut bad = thin;
    le(&mut bad, 36, 4, 0);
    Fixture::new("macho").portable(
        &[
            ("FAT", &fat),
            ("BIG", &thin32),
            ("BAD", &bad),
            ("SHORT", &fat[..100]),
        ],
        r#"
probe :: () -> s32 {
    f, ok := parse_macho_fat(FAT);
    if !ok || !f.wide || !f.big_endian || f.arch_count != 1 return 1;
    a, valid := macho_arch(f,0);
    if !valid || a.data.data != FAT.data+64 return 2;
    m, parsed := parse_macho(a.data);
    if !parsed || !m.wide || m.big_endian || m.cpu != a.cpu || m.command_count != 1 return 3;
    c, got := macho_command(m,0); if !got || c.bytes.count != 152 return 4;
    s, found := macho_segment(m,c);
    if !found || s.name != "__TEXT" || s.address != 0x100000000 || s.section_count != 1 return 5;
    sec, good := macho_section(m,s,0);
    if !good || sec.data != "data" || sec.name != "__text" || sec.segment_name != s.name return 6;
    m, parsed = parse_macho(BIG); if !parsed || m.wide || !m.big_endian return 7;
    c, got = macho_command(m,0); if !got return 8;
    s, found = macho_segment(m,c); if !found || s.address != 0x1234 return 9;
    c.kind = 0x19; // LC_SEGMENT_64 is invalid in a 32-bit image.
    s, found = macho_segment(m,c); if found return 13;
    m, parsed = parse_macho(BAD); if parsed return 10;
    f, ok = parse_macho_fat(SHORT); if !ok return 11;
    a, valid = macho_arch(f,0); if valid return 12;
    return 0;
}
"#,
    );
}

#[test]
fn elf64_file_ranges_do_not_wrap_or_materialize_nobits() {
    let mut b = [0; 256];
    b[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
    for (at, n, value) in [
        (20, 4, 1),
        (40, 8, 64),
        (52, 2, 64),
        (58, 2, 64),
        (60, 2, 3),
        (132, 4, 8),
        (152, 8, u64::MAX),
        (160, 8, 8192), // SHT_NOBITS has no file payload.
        (196, 4, 1),
        (216, 8, u64::MAX),
        (224, 8, 2),
    ] {
        le(&mut b, at, n, value);
    }
    let mut bad = b;
    le(&mut bad, 40, 8, u64::MAX);
    Fixture::new("ranges").portable(
        &[("IMAGE", &b), ("BAD", &bad)],
        r#"
probe :: () -> s32 {
    e, ok := parse_elf(IMAGE); if !ok return 1;
    s, valid := elf_section(e,1); if !valid || s.data.count != 0 || s.size != 8192 return 2;
    s, valid = elf_section(e,2); if valid return 3;
    e, ok = parse_elf(BAD); if ok return 4;
    return 0;
}
"#,
    );
}

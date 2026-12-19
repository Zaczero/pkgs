//! Source-linked assembly from a complete, post-optimization LLVM unit. Only
//! certified definitions start sections. Debug coordinates decorate individual
//! instructions, never decide which ordinary procedures belong to this file.
use std::path::Path;

use jai_base::{HashMap, HashSet};
use jai_session::{AssemblyProcedure, Target};
use serde::Serialize;

mod data;

#[derive(Serialize)]
struct Listing {
    format: &'static str,
    version: u8,
    target: &'static str,
    functions: Vec<Function>,
}

#[derive(Serialize)]
struct Function {
    name: String,
    lines: Vec<(u32, String)>,
}

fn parts(line: &str) -> (&str, &str) {
    line.split_once(char::is_whitespace)
        .map_or((line, ""), |(op, tail)| (op, tail.trim_start()))
}

// LLVM quotes both .file paths and constant bytes using assembler escapes.
// Return the unconsumed suffix; callers choose how much to retain.
fn quoted(input: &str, mut emit: impl FnMut(u8)) -> Option<&str> {
    let mut bytes = input.strip_prefix('"')?.as_bytes().iter();
    loop {
        let byte = match bytes.next().copied()? {
            b'"' => break,
            b'\\' => match bytes.next().copied()? {
                b'"' => b'"',
                b'\\' => b'\\',
                b'b' => 8,
                b'f' => 12,
                b'n' => b'\n',
                b'r' => b'\r',
                b't' => b'\t',
                first @ b'0'..=b'3' => {
                    // LLVM's asm streamer always writes exactly three octal digits.
                    let second = bytes.next()?.checked_sub(b'0').filter(|n| *n < 8)?;
                    let third = bytes.next()?.checked_sub(b'0').filter(|n| *n < 8)?;
                    (first - b'0') * 64 + second * 8 + third
                },
                _ => return None,
            },
            byte => byte,
        };
        emit(byte);
    }
    Some(&input[input.len() - bytes.len()..])
}

// Match the complete path, never a basename shared by different modules.
fn file_path(rest: &str) -> Option<Vec<u8>> {
    let mut path = Vec::new();
    let tail = quoted(rest.trim_start(), |byte| path.push(byte))?.trim_start();
    if tail.starts_with('"') {
        if !path.is_empty() && !path.ends_with(b"/") && !(cfg!(windows) && path.ends_with(b"\\")) {
            path.push(b'/');
        }
        quoted(tail, |byte| path.push(byte))?;
    }
    Some(path)
}

fn same_file_path(candidate: &[u8], source: &[u8]) -> bool {
    if candidate == source {
        return true;
    }
    #[cfg(windows)]
    {
        // LLVM may join .file directory and filename using a forward slash
        // even when the host source key uses native separators. Compare bytes
        // exactly otherwise; do not fold component case or replace characters.
        candidate.len() == source.len()
            && candidate.iter().zip(source).all(|(&left, &right)| {
                left == right || matches!((left, right), (b'/', b'\\') | (b'\\', b'/'))
            })
    }
    #[cfg(unix)]
    false
}

fn macho(target: Target) -> bool {
    matches!(target, Target::MacosX64 | Target::MacosArm64)
}

// Certified procedure keys are LLVM names, not object symbols. Never look
// up a Mach-O register or local branch target as an undecorated procedure.
fn procedure(target: Target, symbol: &str) -> Option<&str> {
    if macho(target) {
        symbol.strip_prefix('_')
    } else {
        Some(symbol)
    }
}

pub(super) fn definition(target: Target, line: &str) -> Option<&str> {
    procedure(target, line.strip_suffix(':')?)
}

fn storage_name(target: Target, symbol: &str) -> &str {
    if macho(target) {
        // LLVM uses both linker-private (l_) and temporary (L_) labels.
        symbol
            .strip_prefix("L_")
            .or_else(|| symbol.strip_prefix("l_"))
            .or_else(|| symbol.strip_prefix('_'))
            .unwrap_or(symbol)
    } else {
        symbol.strip_prefix(".L").unwrap_or(symbol)
    }
}

pub(super) fn implicit_end(target: Target) -> bool {
    matches!(target, Target::WindowsX64 | Target::WindowsArm64) || macho(target)
}

pub(super) enum End {
    Before,
    After,
}

// COFF and Mach-O lack .size. Unwind and debug markers are optional:
// even a leaf without either ends at the next definition, section or EOF.
// A return, blank line or alignment can occur *inside* the function.
pub(super) fn end(target: Target, symbol: &str, line: &str) -> Option<End> {
    let (op, args) = parts(line);
    if !implicit_end(target) {
        return match op {
            ".size" if args.split(',').next().map(str::trim) == Some(symbol) => Some(End::After),
            "end_function" => Some(End::After),
            _ => None,
        };
    }
    match op {
        ".cfi_endproc" | ".seh_endproc" => return Some(End::After),
        ".section"
        | ".text"
        | ".data"
        | ".bss"
        | ".globl"
        | ".def"
        | ".subsections_via_symbols" => return Some(End::Before),
        _ => {},
    }
    let label = line.strip_suffix(':')?;
    let definition = if macho(target) {
        label.starts_with(['_', '"']) || label.starts_with("l_") || label.starts_with("L_")
    } else {
        !label.starts_with(".L") && !label.starts_with(|c: char| c.is_ascii_digit())
    };
    definition.then_some(End::Before)
}

fn symbol_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '.')
}

fn clean(s: &str) -> String {
    s.trim().replace(
        |c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'),
        " ",
    )
}

/// The same names appear on definitions and references, including when a
/// specialized body has no separate definition after optimization.
#[derive(Default)]
struct Symbols<'a> {
    procedures: HashMap<String, AssemblyProcedure>,
    strings: HashMap<&'a str, usize>,
    aggregates: HashMap<&'a str, usize>,
    labels: HashSet<&'a str>,
}

impl<'a> Symbols<'a> {
    fn instruction(
        &mut self,
        target: Target,
        op: &str,
        args: &'a str,
        data: &data::Constants<'_>,
    ) -> String {
        let mut text = String::with_capacity(op.len() + 1 + args.len());
        text.push_str(op);
        if !args.is_empty() {
            text.push(' ');
        }
        let mut rest = args;
        while let Some(start) = rest.find(symbol_char) {
            text.push_str(&rest[..start]);
            let token = &rest[start..];
            let end = token.find(|c| !symbol_char(c)).unwrap_or(token.len());
            let (symbol, tail) = token.split_at(end);
            let bare = storage_name(target, symbol);
            let prefix = &rest[..start];
            if prefix.ends_with(['%', '@', '#']) {
                // Register, relocation kind or immediate, never a procedure.
                text.push_str(symbol);
                rest = tail;
                continue;
            }
            if let Some(proc) = procedure(target, symbol).and_then(|name| self.procedures.get(name))
            {
                text.push_str(&proc.name);
            } else if let Some(proc) = bare
                .strip_suffix("_trace")
                .and_then(|name| self.procedures.get(name))
            {
                text.push_str(&proc.name);
                text.push_str(".trace");
            } else if let Some(kind) = data::ByteStorage::of(bare) {
                let (prefix, table) = match kind {
                    data::ByteStorage::Initializer => (".const", &mut self.aggregates),
                    data::ByteStorage::CString | data::ByteStorage::CountedBytes => {
                        (".str", &mut self.strings)
                    },
                };
                let next = table.len() + 1;
                let number = table.entry(symbol).or_insert(next);
                text.push_str(&format!("{prefix}.{number}"));
            } else if let Some(index) = bare.strip_prefix("__jai_type_info_") {
                text.push_str(".type.");
                text.push_str(index);
            } else {
                if symbol.starts_with(if macho(target) { "L" } else { ".L" }) {
                    self.labels.insert(symbol);
                }
                text.push_str(symbol);
            }
            rest = tail;
        }
        text.push_str(rest);
        if let Some(comment) = data.preview(target, op, args) {
            text.push_str(" # ");
            text.push_str(comment);
        }
        clean(&text)
    }
}

pub(super) fn listing(
    assembly: &str,
    target: Target,
    path: &Path,
    procedures: HashMap<String, AssemblyProcedure>,
    wrapper: Option<(String, String)>,
) -> String {
    let mut symbols = Symbols {
        procedures,
        ..Default::default()
    };
    let source_path = jai_base::path_to_bytes(path);
    let data = data::Constants::new(target, assembly);
    let mut functions = Vec::new();
    let mut files = HashSet::<u32>::default();
    let mut source = 0;
    let mut active: Option<(&str, Function)> = None;
    // The whole entry can fold into a return with no positive source row.
    // Prefer its real definition if one survives, regardless of output order.
    let mut adapter = None;
    let mut standalone = false;
    let mut finish = |(symbol, function): (&str, Function)| {
        if wrapper.as_ref().is_some_and(|(caller, _)| caller == symbol) {
            adapter = Some(function);
        } else {
            standalone |= wrapper.as_ref().is_some_and(|(_, entry)| entry == symbol);
            functions.push(function);
        }
    };
    for line in assembly.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let (op, args) = parts(line);
        if let Some((symbol, function)) = &mut active
            && let Some(boundary) = end(target, symbol, line)
        {
            if op == "end_function" {
                // The assembler boundary has no authored instruction.
                function.lines.push((0, op.to_owned()));
            }
            finish(active.take().unwrap());
            if matches!(boundary, End::After) {
                continue;
            }
        }
        match op {
            ".file" => {
                if let Some((id, rest)) = args.split_once(char::is_whitespace)
                    && let Ok(id) = id.parse::<u32>()
                {
                    if file_path(rest)
                        .as_deref()
                        .is_some_and(|candidate| same_file_path(candidate, &source_path))
                    {
                        files.insert(id);
                    } else {
                        files.remove(&id);
                    }
                }
                continue;
            },
            ".loc" => {
                let mut fields = args.split_ascii_whitespace();
                let file = fields.next().and_then(|id| id.parse::<u32>().ok());
                let number = fields
                    .next()
                    .and_then(|n| n.parse::<u32>().ok())
                    .unwrap_or(0);
                source = if file.is_some_and(|id| files.contains(&id)) {
                    number
                } else {
                    0
                };
                continue;
            },
            // AArch64 compresses jump-table offsets, e.g. (.LBB0_3-.LBB0_1)>>2.
            ".byte" | ".hword" | ".short" | ".long" | ".quad" | ".word" | ".xword"
                if active.is_none() =>
            {
                symbols.labels.extend(
                    args.split(|c| !symbol_char(c))
                        .filter(|s| s.starts_with(if macho(target) { "LBB" } else { ".LBB" })),
                );
                continue;
            },
            _ => {},
        }
        if line.ends_with(':') {
            if let Some((_, function)) = &mut active {
                function.lines.push((0, line.to_owned()));
            } else {
                let Some(label) = definition(target, line) else {
                    continue;
                };
                let name = if let Some((_, entry)) =
                    wrapper.as_ref().filter(|(caller, _)| caller == label)
                {
                    clean(&symbols.procedures[entry].name)
                } else if let Some(proc) = symbols.procedures.get(label).filter(|p| p.in_entry_file)
                {
                    clean(&proc.name)
                } else {
                    continue;
                };
                active = Some((label, Function {
                    name,
                    lines: Vec::new(),
                }));
                source = 0;
            }
            continue;
        }
        let Some((_, function)) = &mut active else {
            continue;
        };
        if op.starts_with(['#', ';'])
            || op.starts_with("//")
            || (op.starts_with('.') && op != ".byte")
        {
            continue;
        }
        let text = symbols.instruction(target, op, args, &data);
        function.lines.push((source, text));
    }
    if implicit_end(target)
        && let Some(item) = active
    {
        finish(item);
    }
    if !standalone && let Some(entry) = adapter {
        functions.push(entry);
    }
    for function in &mut functions {
        function.lines.retain(|(_, text)| {
            text.strip_suffix(':')
                .is_none_or(|label| symbols.labels.contains(label))
        });
    }
    functions.retain(|f| !f.lines.is_empty());
    let target = match target {
        Target::LinuxX64 => "linux-x64",
        Target::WindowsX64 => "windows-x64",
        Target::MacosX64 => "macos-x64",
        _ => target.name(),
    };
    let mut json = serde_json::to_string(&Listing {
        format: "jai-assembly",
        version: 1,
        target,
        functions,
    })
    .expect("serializable listing");
    json.push('\n');
    json
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn split_file_paths_match_native_separators_without_folding_case() {
        let path = file_path(r#""C:\\work" "main.jai""#).unwrap();
        assert!(same_file_path(&path, br"C:\work\main.jai"));
        assert!(!same_file_path(&path, br"C:\Work\main.jai"));
        assert!(!same_file_path(&path, br"C:\other\main.jai"));
        let root = file_path(r#""C:\\" "main.jai""#).unwrap();
        assert!(same_file_path(&root, br"C:\main.jai"));
    }

    #[test]
    fn coff_and_macho_ranges_keep_only_certified_bodies_and_locations() {
        let asm = r#"
        .file 1 "/work" "main.jai"
        .file 2 "/other" "main.jai"
user:
        .loc 1 4 1
        je .LBB0_1
        .loc 2 7 1
        callq lib
.LBB0_1:
        .loc 1 5 1
        leaq .L__jai_string_1(%rip), %rax
        retq
        .def .Lhidden;
        .scl 3;
        .type 32;
        .endef
.Lhidden:
        ud2
lib:
        .loc 1 6 1
        ud2
leaf:
        retq
        .section .rdata,"dr"
.L__jai_string_1:
        .asciz "value"
        .section .debug$S,"dr"
        .byte 1
"#;
        let darwin = r#"
        .file 1 "/work" "main.jai"
        .file 2 "/other" "main.jai"
_user:
Lfunc_begin0:
        .loc 1 4 1
        je LBB0_1
        .loc 2 7 1
        callq _lib
LBB0_1:
        .loc 1 5 1
        leaq L___jai_string_1(%rip), %rax
        retq
Lfunc_end0:
        .cfi_endproc
_lib:
        .loc 1 6 1
        ud2
_leaf:
        retq
        .section __TEXT,__cstring,cstring_literals
L___jai_string_1:
        .asciz "value"
        .section __DWARF,__debug_info,regular,debug
        .byte 1
"#;
        for (target, input, label) in [
            (Target::WindowsX64, asm, ".LBB0_1"),
            (Target::MacosX64, darwin, "LBB0_1"),
        ] {
            let mut procedures = HashMap::default();
            for (symbol, name, in_entry_file) in [
                ("user", "main", true),
                ("leaf", "leaf", true),
                ("lib", "print", false),
            ] {
                procedures.insert(symbol.to_owned(), AssemblyProcedure {
                    name: name.to_owned(),
                    in_entry_file,
                });
            }
            let result = listing(input, target, Path::new("/work/main.jai"), procedures, None);
            let result: serde_json::Value = serde_json::from_str(&result).unwrap();
            assert_eq!(
                result["functions"],
                serde_json::json!([
                    {"name":"main","lines":[
                        [4,format!("je {label}")],[0,"callq print"],[0,format!("{label}:")],
                        [5,r#"leaq .str.1(%rip), %rax # "value""#],[5,"retq"]
                    ]},
                    {"name":"leaf","lines":[[0,"retq"]]}
                ])
            );
        }
    }

    #[test]
    fn darwin_arm64_preserves_registers_and_exact_page_references() {
        let target = Target::MacosArm64;
        let constants = data::Constants::new(
            target,
            r#"
        .section __TEXT,__cstring,cstring_literals
l___jai_string_1:
        .asciz "value"
l___jai_string_2:
        .asciz "prefix"
        .byte 0
"#,
        );
        let mut symbols = Symbols::default();
        symbols.procedures.insert("x0".into(), AssemblyProcedure {
            name: "wrong".into(),
            in_entry_file: true,
        });
        assert_eq!(
            symbols.instruction(
                target,
                "add",
                "x0, x8, l___jai_string_1@PAGEOFF",
                &constants
            ),
            r#"add x0, x8, .str.1@PAGEOFF # "value""#
        );
        for operand in [
            "x0, l___jai_string_1@GOTPAGE",
            "x0, l___jai_string_1@PAGE+1",
            "x0, l___jai_string_2@PAGE",
        ] {
            assert_eq!(constants.preview(target, "adrp", operand), None);
        }
    }

    #[test]
    fn only_a_direct_reference_gets_a_literal_preview() {
        let constants = data::Constants::new(
            Target::LinuxX64,
            r#"
            .section .rodata.str1.1,"aMS",@progbits,1
.L__jai_string_10:
            .asciz "A\tB"
            .size .L__jai_string_10, 4
"#,
        );
        let mut symbols = Symbols::default();
        for (operand, expected) in [
            (
                ".L__jai_string_10(%rip), %rax",
                r#"leaq .str.1(%rip), %rax # "A\tB""#,
            ),
            (
                ".L__jai_string_10+1(%rip), %rax",
                "leaq .str.1+1(%rip), %rax",
            ),
            (
                ".L__jai_string_10(,%rcx,2), %rax",
                "leaq .str.1(,%rcx,2), %rax",
            ),
            (".L__jai_string_100(%rip), %rax", "leaq .str.2(%rip), %rax"),
        ] {
            assert_eq!(
                symbols.instruction(Target::LinuxX64, "leaq", operand, &constants),
                expected
            );
        }
    }

    #[test]
    fn wasm_alignment_does_not_change_the_referenced_offset() {
        let asm = r#"
        .file 1 "/work" "main.jai"
        .section .text.entry,"",@
entry:
        .loc 1 4 1
        i64.load .L__jai_static_bytes+7:p2align=0
        i64.load .L__jai_static_bytes:p2align=0
        end_function
        .section .rodata..L__jai_static_bytes,"",@
.L__jai_static_bytes:
        .ascii "Hello, Sailor!\n"
        .size .L__jai_static_bytes, 15
"#;
        let mut procedures = HashMap::default();
        procedures.insert("main".to_owned(), AssemblyProcedure {
            name: "main".to_owned(),
            in_entry_file: true,
        });
        let result = listing(
            asm,
            Target::Wasm64,
            Path::new("/work/main.jai"),
            procedures,
            Some(("entry".to_owned(), "main".to_owned())),
        );
        let result: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(
            result["functions"],
            serde_json::json!([{"name": "main", "lines": [
                [4, "i64.load .str.1+7:p2align=0"],
                [4, r#"i64.load .str.1:p2align=0 # "Hello, Sailor!\n""#],
                [0, "end_function"]
            ]}])
        );
    }

    #[test]
    fn jump_table_targets_survive_compression_and_non_function_sizes() {
        let asm = r#"
act:
        adr x10, .Ltmp1
        br x10
.Ltmp1:
        .size unrelated, 4
.LBB0_1:
        ret
.LBB0_2:
        ret
.LBB0_3:
        ret
        .size act, .-act
.LJTI0_0:
        .byte (.LBB0_3-.LBB0_1)>>2
        .hword (.LBB0_2-.LBB0_1)>>2
"#;
        let mut procedures = HashMap::default();
        procedures.insert("act".to_owned(), AssemblyProcedure {
            name: "act".to_owned(),
            in_entry_file: true,
        });
        let result = listing(
            asm,
            Target::LinuxArm64,
            Path::new("/work/main.jai"),
            procedures,
            None,
        );
        let result: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(
            result["functions"][0]["lines"],
            serde_json::json!([
                [0, "adr x10, .Ltmp1"],
                [0, "br x10"],
                [0, ".Ltmp1:"],
                [0, ".LBB0_1:"],
                [0, "ret"],
                [0, ".LBB0_2:"],
                [0, "ret"],
                [0, ".LBB0_3:"],
                [0, "ret"]
            ])
        );
    }

    #[test]
    fn full_paths_and_function_boundaries_control_source_attribution() {
        let asm = r#"
        .file 1 "/work/other" "main.jai"
        .file 2 "/work" "main.jai"
lib:
        .loc 2 4 1
        retq
        .size lib, .-lib
user:
        pushq %rax
        .loc 2 5 1
        je .LBB0_1
.Ltmp0:
        .loc 1 4 1
        callq lib@PLT
        .loc 2 0 0
        popq %rax
.LBB0_1:
        .loc 2 6 1
        retq
        .size user, .-user
"#;
        let mut procedures = HashMap::default();
        for (symbol, name, in_entry_file) in [
            ("lib", "print", false),
            ("user", "main", true),
            ("rax", "not_a_register", false),
            ("PLT", "not_a_relocation", false),
        ] {
            procedures.insert(symbol.to_owned(), AssemblyProcedure {
                name: name.to_owned(),
                in_entry_file,
            });
        }
        let result = listing(
            asm,
            Target::LinuxX64,
            Path::new("/work/main.jai"),
            procedures,
            None,
        );
        let result: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(
            result["functions"],
            serde_json::json!([{"name":"main","lines":[
                [0,"pushq %rax"],[5,"je .LBB0_1"],[0,"callq print@PLT"],[0,"popq %rax"],[0,".LBB0_1:"],[6,"retq"]
            ]}])
        );
    }
}

//! Bounded previews of immutable data emitted by LLVM for instruction operands.

use std::fmt::Write;

use jai_base::HashMap;
use jai_session::Target;

use super::parts;

pub(super) struct Constants<'a>(HashMap<&'a str, String>);

impl<'a> Constants<'a> {
    /// Index exact assembly labels, not mangled names or display names. Only
    /// recognize compiler-issued storage and scalar constant-pool entries.
    pub(super) fn new(target: Target, assembly: &'a str) -> Self {
        let mut constants = HashMap::default();
        let mut lines = assembly
            .lines()
            .map(str::trim)
            .filter(|line| {
                !line.is_empty()
                    && (!is_comment(line)
                        || matches!(*line, "#APP" | "#NO_APP" | "//APP" | "//NO_APP"))
            })
            .peekable();
        let mut rodata = "";
        let mut inline = false;
        while let Some(line) = lines.next() {
            let (opcode, operands) = parts(line);
            match opcode {
                "#APP" | "//APP" => inline = true,
                "#NO_APP" | "//NO_APP" => inline = false,
                ";" if operands == "InlineAsm Start" => inline = true,
                ";" if operands == "InlineAsm End" => inline = false,
                _ if inline => {},
                ".section" => {
                    let mut fields = operands.split(',').map(str::trim);
                    let section = fields.next().unwrap_or("");
                    rodata = match (target, section, fields.next()) {
                        (
                            Target::MacosX64 | Target::MacosArm64,
                            "__TEXT",
                            Some("__const" | "__cstring"),
                        )
                        | (Target::WindowsX64 | Target::WindowsArm64, ".rdata", Some(r#""dr""#)) => {
                            section
                        },
                        (Target::LinuxX64 | Target::LinuxArm64 | Target::Wasm64, ..)
                            if section == ".rodata" || section.starts_with(".rodata.") =>
                        {
                            section
                        },
                        _ => "",
                    };
                },
                ".text" | ".data" | ".bss" | ".pushsection" | ".popsection" | ".previous" => {
                    rodata = ""
                },
                _ if !rodata.is_empty() => {
                    let Some(symbol) = opcode.strip_suffix(':') else {
                        continue;
                    };
                    let Some(value) = lines.peek().copied() else {
                        break;
                    };
                    let name = super::storage_name(target, symbol);
                    if let Some(kind) = ByteStorage::of(name) {
                        if let Some((preview, len)) = quoted_data(value, kind) {
                            lines.next();
                            let complete = if super::implicit_end(target) {
                                lines.peek().is_none_or(|line| object_boundary(line))
                            } else {
                                lines.peek().and_then(|line| object_size(line, symbol)) == Some(len)
                            };
                            if complete {
                                constants.insert(symbol, preview);
                            }
                        }
                    } else if let Some((pool, slot)) =
                        symbol.strip_prefix(".LCPI").and_then(|s| s.split_once('_'))
                        && digits(pool)
                        && digits(slot)
                        && let Some(scalar) = scalar_bits(rodata, value)
                    {
                        lines.next();
                        if lines.peek().is_none_or(|line| object_boundary(line)) {
                            constants.insert(symbol, scalar);
                        }
                    }
                },
                _ => {},
            }
        }
        Self(constants)
    }

    /// Recognize complete direct operands in LLVM's target syntax, never a
    /// symbol found in an expression, suffix, or indexed memory operand.
    pub(super) fn preview(&self, target: Target, op: &str, args: &str) -> Option<&str> {
        if self.0.is_empty() || op.starts_with('.') || args.contains(['"', ';']) {
            return None;
        }
        match target {
            Target::LinuxX64 | Target::WindowsX64 | Target::MacosX64 => {
                // Commas inside the addressing tuple are not operand boundaries.
                if args.contains('#') {
                    return None;
                }
                let mut depth = 0usize;
                args.split(|c| match c {
                    '(' => {
                        depth += 1;
                        false
                    },
                    ')' => {
                        depth = depth.saturating_sub(1);
                        false
                    },
                    ',' => depth == 0,
                    _ => false,
                })
                .find_map(|operand| {
                    let operand = operand.trim();
                    self.comment(
                        operand
                            .strip_prefix('$')
                            .unwrap_or_else(|| operand.strip_suffix("(%rip)").unwrap_or(operand)),
                    )
                })
            },
            Target::LinuxArm64 | Target::WindowsArm64 | Target::MacosArm64 => {
                self.comment(arm64_symbol(target, op, args)?)
            },
            Target::Wasm64 => self.comment(wasm_symbol(op, args)?),
        }
    }

    fn comment(&self, symbol: &str) -> Option<&str> {
        self.0.get(symbol).map(String::as_str)
    }
}

fn arm64_symbol<'a>(target: Target, op: &str, args: &'a str) -> Option<&'a str> {
    fn low12(target: Target, operand: &str) -> Option<&str> {
        let operand = operand.trim();
        if target == Target::MacosArm64 {
            return operand.strip_suffix("@PAGEOFF");
        }
        operand
            .strip_prefix("#:lo12:")
            .or_else(|| operand.strip_prefix(":lo12:"))
    }

    if args.contains("//") {
        return None;
    }
    let (_, args) = args.split_once(',')?;
    let args = args.trim();
    match op {
        "adrp" if target == Target::MacosArm64 => args.strip_suffix("@PAGE"),
        "adr" | "adrp" => Some(args),
        "ldr" | "ldrsw" if !args.starts_with('[') => Some(args),
        "add" => low12(target, args.split_once(',')?.1),
        "ldr" | "ldrb" | "ldrh" | "ldrsb" | "ldrsh" | "ldrsw" => {
            // No writeback or post-index after the bracket, and the relocation
            // is the complete offset operand within it.
            let addr = args.strip_prefix('[')?.strip_suffix(']')?;
            let (base, offset) = addr.split_once(',')?;
            let base = base.trim();
            if !(base == "sp" || base.strip_prefix('x').is_some_and(digits)) {
                return None;
            }
            low12(target, offset)
        },
        _ => None,
    }
}

fn wasm_symbol<'a>(op: &str, args: &'a str) -> Option<&'a str> {
    if matches!(op, "i32.const" | "i64.const") {
        return Some(args);
    }
    let (ty, memory_op) = op.split_once('.')?;
    if !matches!(ty, "i32" | "i64" | "f32" | "f64" | "v128")
        || !(memory_op.starts_with("load") || memory_op.starts_with("store"))
    {
        return None;
    }
    // LLVM spells an explicit power-of-two alignment after the displacement;
    // it says nothing about the symbol or its addend. Do not ignore other suffixes.
    if let Some((symbol, alignment)) = args.split_once(":p2align=") {
        matches!(alignment, "0" | "1" | "2" | "3" | "4").then_some(symbol)
    } else {
        Some(args)
    }
}

fn is_comment(line: &str) -> bool {
    line.starts_with('#') || line.starts_with("//")
}

fn digits(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|c| c.is_ascii_digit())
}

#[derive(Clone, Copy)]
pub(super) enum ByteStorage {
    CString,
    CountedBytes,
    Initializer,
}

impl ByteStorage {
    pub(super) fn of(name: &str) -> Option<Self> {
        if name.strip_prefix("__jai_string_").is_some_and(digits) {
            Some(Self::CString)
        } else if name == "__jai_static_bytes"
            || name.strip_prefix("__jai_static_bytes.").is_some_and(digits)
        {
            Some(Self::CountedBytes)
        } else if name.starts_with("__jai_aggregate_constant_") {
            Some(Self::Initializer)
        } else {
            None
        }
    }
}

// No second value, padding/zero-fill, or other data directive. LLVM
// emits no object sizes in COFF/Mach-O, even for a single string.
fn object_boundary(line: &str) -> bool {
    let opcode = parts(line).0;
    opcode.ends_with(':')
        || matches!(
            opcode,
            ".section" | ".text" | ".p2align" | ".subsections_via_symbols"
        )
}

fn object_size(line: &str, symbol: &str) -> Option<usize> {
    let (".size", operands) = parts(line) else {
        return None;
    };
    let (name, size) = operands.split_once(',')?;
    if name.trim_end() != symbol {
        return None;
    }
    parts(size.trim_start()).0.parse().ok()
}

fn quoted_data(line: &str, kind: ByteStorage) -> Option<(String, usize)> {
    const MAX_COMMENT_BYTES: usize = 96;
    let (directive, data) = parts(line);
    // LLVM emits .asciz when the byte array ends in NUL, .ascii otherwise.
    // For ordinary string storage that last NUL is implicit, not Jai text.
    let terminator = match (directive, kind) {
        (".asciz", _) => 1,
        (".ascii", ByteStorage::CountedBytes | ByteStorage::Initializer) => 0,
        _ => return None,
    };
    let mut prefix = Vec::new();
    let mut len = 0;
    let tail = super::quoted(data, |byte| {
        if len < MAX_COMMENT_BYTES {
            prefix.push(byte);
        }
        len += 1;
    })?
    .trim_start();
    if !(tail.is_empty() || is_comment(tail)) {
        return None;
    }
    // A computed byte range may be a formatted field or a binary table.
    // Preview only complete, printable initializers. Counted output and
    // authored strings keep their escaped byte and truncation semantics.
    if matches!(kind, ByteStorage::Initializer)
        && (terminator != 0
            || len != prefix.len()
            || std::str::from_utf8(&prefix)
                .ok()?
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\t' | '\n' | '\r')))
    {
        return None;
    }
    if terminator == 1 && matches!(kind, ByteStorage::CountedBytes) && len < MAX_COMMENT_BYTES {
        prefix.push(0);
    }
    let mut preview = String::from("\"");
    let mut rendered = 0;
    let mut escaped = String::new();
    'chunks: for chunk in prefix.utf8_chunks() {
        for c in chunk.valid().chars() {
            escaped.clear();
            match c {
                '\n' => escaped.push_str("\\n"),
                '\r' => escaped.push_str("\\r"),
                '\t' => escaped.push_str("\\t"),
                '\\' => escaped.push_str("\\\\"),
                '"' => escaped.push_str("\\\""),
                // Also escape invisible direction overrides and line separators.
                c if c.is_control()
                    || matches!(c, '\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
                {
                    for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                        write!(escaped, "\\x{byte:02x}").unwrap();
                    }
                },
                c => escaped.push(c),
            }
            if preview.len() + escaped.len() > MAX_COMMENT_BYTES - 4 {
                break 'chunks;
            }
            preview.push_str(&escaped);
            rendered += c.len_utf8();
        }
        for byte in chunk.invalid() {
            if preview.len() + 4 > MAX_COMMENT_BYTES - 4 {
                break 'chunks;
            }
            write!(preview, "\\x{byte:02x}").unwrap();
            rendered += 1;
        }
    }
    let size = len + terminator;
    let text_len = match kind {
        ByteStorage::CString => len,
        ByteStorage::CountedBytes | ByteStorage::Initializer => size,
    };
    if rendered < text_len {
        preview.push('…');
    }
    preview.push('"');
    Some((preview, size))
}

fn scalar_bits(section: &str, line: &str) -> Option<String> {
    let (directive, operands) = parts(line);
    let (literal, tail) = parts(operands);
    if !(tail.is_empty() || is_comment(tail)) {
        return None;
    }
    let hex = literal.strip_prefix("0x")?;
    if hex.is_empty() || !hex.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    // Section and directive give width, not type. LLVM-C omits verbose
    // comments, so preview the stored bits, not an assumed float or integer.
    match (section, directive) {
        (".rodata.cst4", ".long" | ".word") => {
            let bits = u32::from_str_radix(hex, 16).ok()?;
            Some(format!("0x{bits:08x}"))
        },
        (".rodata.cst8", ".quad" | ".xword") => {
            let bits = u64::from_str_radix(hex, 16).ok()?;
            Some(format!("0x{bits:016x}"))
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immutable_llvm_literals_render_as_quoted_text() {
        let constants = Constants::new(
            Target::LinuxX64,
            r#"
    .section .rodata.str1.1,"aMS",@progbits,1
.L__jai_string_2147483731:
    .asciz "Sailor"
    .size .L__jai_string_2147483731, 7
    .section .rodata.__jai_string_2147483732,"S",@
__jai_string_2147483732:
    .asciz "\033[34m\"Hello # %!\"\n\t\\\360\237\214\263"
    .size __jai_string_2147483732, 25
.L__jai_static_bytes.1:
    .ascii "\377"
    .size .L__jai_static_bytes.1, 1
    .section .rodata.cst4,"aM",@progbits,4
.L__jai_static_bytes.2:
    .asciz "yes" // a quoted literal with an AArch64 comment
    .size .L__jai_static_bytes.2, 4
"#,
        );
        assert_eq!(
            constants.comment(".L__jai_string_2147483731"),
            Some(r#""Sailor""#)
        );
        assert_eq!(
            constants.comment("__jai_string_2147483732"),
            Some(r#""\x1b[34m\"Hello # %!\"\n\t\\🌳""#)
        );
        assert_eq!(
            constants.comment(".L__jai_static_bytes.1"),
            Some(r#""\xff""#)
        );
        assert_eq!(
            constants.comment(".L__jai_static_bytes.2"),
            Some(r#""yes\x00""#)
        );
        assert_eq!(constants.comment("__jai_string_2147483731"), None);
    }

    #[test]
    fn previews_require_an_exact_operand_in_the_target_dialect() {
        let constants = Constants::new(
            Target::LinuxX64,
            r#"
.section .rodata.cst4
.LCPI0_0:
    .long 0x1234
"#,
        );
        for (target, op, args) in [
            (Target::LinuxX64, "movabsq", "$.LCPI0_0, %rax"),
            (Target::LinuxX64, "leaq", ".LCPI0_0(%rip), %rax"),
            (Target::LinuxArm64, "adrp", "x8, .LCPI0_0"),
            (Target::LinuxArm64, "ldr", "s0, .LCPI0_0"),
            (Target::LinuxArm64, "add", "x0, x8, :lo12:.LCPI0_0"),
            (Target::LinuxArm64, "ldr", "d0, [x8, :lo12:.LCPI0_0]"),
            (Target::LinuxArm64, "ldrb", "w0, [x8, #:lo12:.LCPI0_0]"),
            (Target::Wasm64, "i64.const", ".LCPI0_0"),
            (Target::Wasm64, "i64.load", ".LCPI0_0"),
            (Target::Wasm64, "i64.load", ".LCPI0_0:p2align=0"),
        ] {
            assert_eq!(
                constants.preview(target, op, args),
                Some("0x00001234"),
                "{op} {args}"
            );
        }
        for (target, op, args) in [
            (Target::LinuxX64, "movq", "other + .LCPI0_0, %rax"),
            (Target::LinuxX64, "movq", ".LCPI0_0+0(%rip), %rax"),
            (Target::LinuxX64, "movq", ".LCPI0_0(,%rcx,2), %rax"),
            (Target::LinuxX64, "movq", ".LCPI0_0(, .LCPI0_0,2), %rax"),
            (Target::LinuxX64, "movq", ".LCPI0_0@GOTPCREL(%rip), %rax"),
            (Target::LinuxX64, "movq", "%rax, %rbx # .LCPI0_0"),
            (Target::LinuxArm64, "adrp", "x8, :got:.LCPI0_0"),
            (Target::LinuxArm64, "adrp", "x8, .LCPI0_0+1"),
            (Target::LinuxArm64, "adrp", "x8 // fake, .LCPI0_0"),
            (Target::LinuxArm64, "add", "x0, x8, :lo12:.LCPI0_0, lsl #12"),
            (Target::LinuxArm64, "ldr", "d0, [x8, :lo12:.LCPI0_0+8]"),
            (Target::LinuxArm64, "ldr", "d0, [x8, :lo12:.LCPI0_0]!"),
            (Target::LinuxArm64, "ldr", "d0, [x8, :lo12:.LCPI0_0], #8"),
            (Target::LinuxArm64, "ldr", "d0, [x8, :got_lo12:.LCPI0_0]"),
            (Target::Wasm64, "i64.load", ".LCPI0_0+7:p2align=0"),
            (Target::Wasm64, "i64.load", ".LCPI0_0:p2align=0:other"),
            (Target::Wasm64, "i64.load", ".LCPI0_0:p2align=00"),
            (Target::Wasm64, "i64.load", ".LCPI0_0:p2align=0, 3"),
            (Target::Wasm64, "i64.const", ".LCPI0_0:p2align=0"),
        ] {
            assert_eq!(constants.preview(target, op, args), None, "{op} {args}");
        }
    }

    #[test]
    fn comments_are_bounded_and_end_at_an_escape_or_character_boundary() {
        let literal = "🌳".repeat(80) + r"\033";
        let asm = format!(
            ".section .rodata.str1.1,\"aMS\",@progbits,1\n.L__jai_string_1:\n.asciz \"{literal}\"\n.size .L__jai_string_1, 322\n"
        );
        let constants = Constants::new(Target::LinuxX64, &asm);
        let comment = constants.comment(".L__jai_string_1").unwrap();
        assert!(comment.len() <= 96);
        assert!(comment.starts_with("\"🌳") && comment.ends_with("…\""));
        assert!(comment[1..comment.len() - 4].chars().all(|c| c == '🌳'));
    }

    #[test]
    fn only_a_single_supported_object_gets_a_comment() {
        let constants = Constants::new(
            Target::LinuxX64,
            r#"
    .section .data,"aw",@progbits
.L__jai_string_1:
    .asciz "mutable"
    .size .L__jai_string_1, 8
    .section .rodata.str1.1,"aMS",@progbits,1
other:
    .asciz "not a Jai string"
    .size other, 17
.L__jai_string_2:
    .asciz "extra bytes"
    .byte 1
    .size .L__jai_string_2, 13
.L__jai_string_3:
    .asciz "wrong size"
    .size .L__jai_string_3, 10
.L__jai_string_4:
    .asciz "bad \1223", "second argument"
    .size .L__jai_string_4, 23
.L__jai_string_5:
    .quad other
    .size .L__jai_string_5, 8
    #APP
.L__jai_string_6:
    .asciz "inline"
    .size .L__jai_string_6, 7
    #NO_APP
    //APP
.L__jai_string_7:
    .asciz "inline"
    .size .L__jai_string_7, 7
    //NO_APP
    .section .rodata.cst4,"aM",@progbits,4
.LCPI26_0:
    .long 0x3f9e0653
.LCPI26_1:
    .long 0x3e060a92
    .long 0x3e060a92
.LCPI26_3:
    .word 0xff // AArch64
.LCPI26_4:
    .long 0x1234, 0x5678
.LCPI26_5:
    .long 0x100000000
    .section .rodata.cst8,"aM",@progbits,8
.LCPI26_2:
    .quad 0x8000000000000000
.LCPI26_6:
    .xword 0xc00921fb54442d18
    .section .rodata.cst16,"aM",@progbits,16
.LCPI26_7:
    .xword 0xc00921fb54442d18
    .xword 0xc00921fb54442d18
    .text
"#,
        );
        assert_eq!(constants.comment(".LCPI26_0"), Some("0x3f9e0653"));
        assert_eq!(constants.comment(".LCPI26_2"), Some("0x8000000000000000"));
        assert_eq!(constants.comment(".LCPI26_3"), Some("0x000000ff"));
        assert_eq!(constants.comment(".LCPI26_6"), Some("0xc00921fb54442d18"));
        for name in [
            ".LCPI26_1",
            ".LCPI26_4",
            ".LCPI26_5",
            ".LCPI26_7",
            "other",
            ".L__jai_string_1",
            ".L__jai_string_2",
            ".L__jai_string_3",
            ".L__jai_string_4",
            ".L__jai_string_5",
            ".L__jai_string_6",
            ".L__jai_string_7",
        ] {
            assert_eq!(constants.comment(name), None, "{name}");
        }
    }
}

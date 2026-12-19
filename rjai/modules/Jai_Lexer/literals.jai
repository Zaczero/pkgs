// Literal scanners leave punctuation following the literal for the next token.
#scope_module
Unicode :: #import "Unicode";

hex_digit :: (c: u8) -> int {
    if digit(c) return cast(int) c-48;
    if c >= #char "A" && c <= #char "F" return cast(int) c-55;
    if c >= #char "a" && c <= #char "f" return cast(int) c-87;
    return 16;
}

// Return the source length, UTF-8/byte result and its length. Escapes never
// expand beyond their spelling; the caller can reserve the raw body length.
escape :: (s: string, i: int, out: *u8) -> int, int {
    c := byte_at(s, i+1);
    if c == {
        case #char "a"; out[0] = 7;
        case #char "b"; out[0] = 8;
        case #char "e"; out[0] = 27;
        case #char "f"; out[0] = 12;
        case #char "n"; out[0] = 10;
        case #char "r"; out[0] = 13;
        case #char "t"; out[0] = 9;
        case #char "v"; out[0] = 11;
        case #char "0"; out[0] = 0;
        case #char "\""; #through; case #char "'"; #through; case #char "\\"; out[0] = c;
        case #char "%"; out[0] = 92; out[1] = 37; return 2, 2;
        case #char "x"; #through; case #char "d"; #through; case #char "u"; #through; case #char "U";
            n := 2; radix := 16;
            if c == #char "d" { radix = 10; n = 3; }
            if c == #char "u" n = 4;
            if c == #char "U" n = 8;
            value: u32;
            for k: 0..n-1 {
                d := hex_digit(byte_at(s, i+2+k));
                if d >= radix return 2+k, 0;
                value = value * cast(u32) radix + cast(u32) d;
            }
            if c == #char "x" || c == #char "d" {
                if value > 255 return 2+n, 0;
                out[0] = cast(u8) value; return 2+n, 1;
            }
            view := string.{count = 4, data = out};
            width, status := Unicode.character_utf32_to_utf8(value, *view);
            return 2+n, width;
        case; return 1, 0;
    }
    return 2, 1;
}

quoted :: (s: string, start: int, t: *Token, l: *Lexer, allocator: Allocator, values: bool) -> int {
    q := s[start]; i := start+1; escaped := false;
    t.type = ifx q == #char "'" then Token_Type.CHARACTER else Token_Type.STRING;
    while i < s.count && s[i] != q {
        if q == #char "'" && newline(s[i]) break;
        if s[i] == #char "\\" {
            escaped = true; i += 1;
            if i == s.count break;
        }
        if newline(s[i]) note_newline(l, i);
        i += 1;
    }
    if i == s.count || s[i] != q { t.error = "unterminated quoted literal"; return i; }
    body := slice(s, start+1, i);
    if escaped && (l.parse_escape_sequences || q == #char "'") {
        // Preflight length is bounded by the source spelling, even with Unicode escapes.
        dst: *u8;
        if values || q == #char "'" {
            dst = decoded_storage(l, body.count, allocator);
            if dst == null { t.error = "out of memory decoding literal"; return i+1; }
        } else l.literal_deferred = true;
        pos := 0; written := 0;
        while pos < body.count {
            if body[pos] == 92 {
                bytes: [4]u8;
                used, width := escape(body, pos, bytes.data);
                if width == 0 { t.error = "invalid literal escape"; return i+1; }
                if dst for k: 0..width-1 dst[written+k] = bytes[k];
                pos += used; written += width;
            } else {
                if dst dst[written] = body[pos];
                pos += 1; written += 1;
            }
        }
        if dst t.string_value = .{count = written, data = dst};
    } else t.string_value = body;
    if q == #char "'" {
        value, width, status := Unicode.character_utf8_to_utf32(t.string_value.data, t.string_value.count);
        if status != .CONVERSION_OK || width != t.string_value.count t.error = "expected one character";
        else t.integer_value = value;
    }
    return i+1;
}

here_string :: (s: string, header: int, t: *Token, l: *Lexer, allocator: Allocator, values: bool) -> int {
    i := header;
    while i < s.count && !newline(s[i]) i += 1;
    last := i;
    while last > header && horizontal(s[last-1]) last -= 1;
    first := last;
    while first > header && !horizontal(s[first-1]) first -= 1;
    if first == last || first == header { t.error = "expected #string delimiter"; return i; }
    delimiter := slice(s, first, last);
    for c: delimiter {
        if c == #char "," || c == #char "\\" || c == #char "%" { t.error = "invalid #string delimiter"; return i; }
    }
    if byte_at(s, i) == #char "\r" { note_newline(l, i); i += 1; }
    if byte_at(s, i) == #char "\n" { note_newline(l, i); i += 1; }
    body := i;
    crlf := false; k := header;
    while k < first {
        if s[k] == #char "," {
            k += 1; while k < first && horizontal(s[k]) k += 1;
            if starts_at(s, k, "cr") && (horizontal(byte_at(s, k+2)) || byte_at(s, k+2) == #char ",") crlf = true;
        } else k += 1;
    }
    extra := 0;
    while i < s.count {
        line := i;
        while horizontal(byte_at(s, i)) i += 1;
        if starts_at(s, i, delimiter) {
            end := i+delimiter.count; suffix := byte_at(s, end);
            if horizontal(suffix) {
                tail := end;
                while horizontal(byte_at(s, tail)) tail += 1;
                suffix = byte_at(s, tail);
            }
            if suffix == 0 || newline(suffix) || suffix == #char ";" || suffix == #char "," || suffix == #char ")" || suffix == #char "]" || suffix == #char "}" {
                t.type = .STRING; t.string_value = slice(s, body, line);
                if crlf && extra > 0 {
                    if !values { l.literal_deferred = true; return end; }
                    size := line-body+extra;
                    dst := decoded_storage(l, size, allocator);
                    if dst == null { t.error = "out of memory normalizing here string"; return end; }
                    j := body; n := 0;
                    while j < line {
                        if newline(s[j]) {
                            if s[j] == #char "\r" && byte_at(s, j+1) == #char "\n" j += 1;
                            dst[n] = 13; n += 1; dst[n] = 10;
                        } else dst[n] = s[j];
                        j += 1; n += 1;
                    }
                    t.string_value = .{count = size, data = dst};
                }
                return end;
            }
        }
        while i < s.count && !newline(s[i]) i += 1;
        if byte_at(s, i) == #char "\r" {
            note_newline(l, i); i += 1;
            if byte_at(s, i) == #char "\n" { note_newline(l, i); i += 1; }
            else extra += 1;
        } else if byte_at(s, i) == #char "\n" { note_newline(l, i); i += 1; extra += 1; }
    }
    t.error = "unterminated #string"; return i;
}

numeric :: (s: string, start: int, t: *Token, l: *Lexer, values: bool) -> int {
    t.type = .NUMBER;
    i := start; radix := 10; bits := false;
    if s[i] == #char "0" {
        k := i+1; while byte_at(s, k) == #char "_" k += 1;
        prefix := byte_at(s, k) | cast(u8) 32;
        if prefix == #char "x" || prefix == #char "h" { radix = 16; bits = prefix == #char "h"; }
        if prefix == #char "b" radix = 2;
        if prefix == #char "o" && k == i+1 radix = 8;
        if radix != 10 i = k+1;
    }
    whole: u64; overflow := false;
    mantissa_start := i; fraction := false; digits := 0; fractional_digits := 0;
    while i < s.count {
        c := s[i]; d := hex_digit(c);
        if d < radix {
            if whole > (0xffffffffffffffff-cast(u64) d)/cast(u64) radix overflow = true;
            else whole = whole*cast(u64) radix+cast(u64) d;
            if fraction fractional_digits += 1;
            digits += 1;
        } else if c == #char "." && !fraction && !bits && (radix == 10 || radix == 16) && byte_at(s, i+1) != #char "." {
            if radix == 16 && digits == 0 t.error = "missing hexadecimal integer part";
            fraction = true;
        } else if c != #char "_" break;
        i += 1;
    }
    mantissa_end := i;
    c := byte_at(s, i) | cast(u8) 32;
    exp_part := !bits && ((radix == 10 && c == #char "e") || (radix == 16 && c == #char "p"));
    exponent := 0;
    if exp_part {
        i += 1;
        neg := byte_at(s, i) == #char "-";
        signed := neg || byte_at(s, i) == 43;
        if signed i += 1;
        else if !digit(byte_at(s, i)) t.error = "expected exponent digits";
        any := false;
        while digit(byte_at(s, i)) || byte_at(s, i) == #char "_" {
            if s[i] != #char "_" {
                any = true;
                if exponent < 0x100000000000000 exponent = exponent*10+cast(int) (s[i]-48);
            }
            i += 1;
        }
        if !any t.error = "missing exponent";
        if neg exponent = -exponent;
    }
    if digits == 0 t.error = "missing digits";
    if radix != 10 && (digit(byte_at(s, i)) || letter(byte_at(s, i))) {
        t.error = "digit outside literal radix";
        while digit(byte_at(s, i)) || letter(byte_at(s, i)) i += 1;
    }
    if bits {
        t.value_flags = .FLOAT;
        if digits == 16 t.float64_value = (cast(*float64) *whole).*;
        else if digits == 4 || digits == 8 {
            narrow := cast(u32) whole;
            t.float64_value = cast(float64) (cast(*float32) *narrow).*;
        } else t.error = "expected 4, 8 or 16 hexadecimal float digits";
    } else if fraction || exp_part {
        t.value_flags = .FLOAT;
        if radix == 16 exponent -= 4*fractional_digits;
        else exponent -= fractional_digits;
        if !values { l.literal_deferred = true; return i; }
        t.float64_value = rounded_float(slice(s, mantissa_start, mantissa_end), radix, exponent, whole, !overflow);
    } else if overflow t.error = "integer does not fit u64";
    else t.integer_value = whole;
    return i;
}

// A streaming source lexer. Byte offsets are zero-based, lines and byte-columns
// one-based; token ends are exclusive. CRLF counts as one newline. Token text
// borrows the input. Decoded strings and canonicalized names are valid until the next scan or reset.
// Reset with set_input_from_string(*lexer, "") before dropping an owning lexer.
// A borrowed source must outlive the lexer and cannot alias its owned storage.
// Do not copy a live lexer. Peeking twice is idempotent; eating requires no prior peek.
#load "kinds.jai";
#load "literals.jai";
#load "float_value.jai";
#load "unicode_classes.jai";

Token :: struct {
    type: Token_Type;
    text, string_value: string;
    ident_value: struct { name: string; };
    start, end, l0, c0, l1, c1: int;
    error: string;
    integer_value: u64;
    float64_value: float64;
    value_flags: enum_flags { FLOAT; };
}
Lexer :: struct {
    input: string;
    offset: int;
    line, column: int = 1;
    reported_error: bool;
    decoded: *u8;
    decode_allocator: Allocator;
    owned_input: bool;
    input_allocator: Allocator;
    parse_escape_sequences := true;
    cached: bool;
    token: Token;
    literal_deferred: bool;
}
set_input_from_string :: (lexer: *Lexer, input: string) {
    if lexer.decoded != null Basic.free(lexer.decoded, lexer.decode_allocator);
    if lexer.owned_input Basic.free(lexer.input.data, lexer.input_allocator);
    decode := lexer.parse_escape_sequences;
    lexer.* = .{input = input, line = 1, column = 1, parse_escape_sequences = decode};
}
// Consumes into caller storage. Text borrows the source. By default expensive
// literal values are deferred; request them now with decode_values, or call
// decode_literal before another scan/reset. Token kinds and errors are eager.
next_token :: (lexer: *Lexer, token: *Token, skip_comments := false, decode_values := false, allocator := context.allocator) {
    read_token(lexer, token, skip_comments, decode_values, allocator);
    lexer.cached = false;
}

// Only the latest next_token output may be materialized. Its decoded storage belongs to
// the lexer and has the same lifetime as an eagerly decoded value.
decode_literal :: (lexer: *Lexer, token: *Token, allocator := context.allocator) {
    if !lexer.literal_deferred return;
    lexer.literal_deferred = false;
    start := token.start; end := token.end;
    l0 := token.l0; l1 := token.l1; c0 := token.c0; c1 := token.c1;
    view: Lexer;
    view.input = token.text;
    owner := ifx allocator.proc then allocator else context.allocator;
    scan_token(*view, token, owner, true);
    token.start = start; token.end = end;
    token.l0 = l0; token.l1 = l1; token.c0 = c0; token.c1 = c1;
    lexer.decoded = view.decoded;
    lexer.decode_allocator = view.decode_allocator;
    if token.type == .ERROR lexer.reported_error = true;
}

// skip_comments consumes leading comment tokens, not the returned token.
peek_next_token :: (lexer: *Lexer, skip_comments := false, allocator := context.allocator) -> Token {
    read_token(lexer, *lexer.token, skip_comments, true, allocator);
    lexer.cached = true;
    return lexer.token;
}
eat_token :: (lexer: *Lexer, skip_comments := false, allocator := context.allocator) -> Token {
    next_token(lexer, *lexer.token, skip_comments, true, allocator);
    return lexer.token;
}
report_parse_error :: (lexer: *Lexer, format: string, arguments: ..Any) {
    lexer.reported_error = true;
    Basic.log_error(format, ..arguments);
}

#if OS != .WASM {
    // On failure the previous input and its tokens remain live.
    set_input_from_file :: (lexer: *Lexer, path: string, allocator := context.allocator) -> bool {
        File :: #import "File";
        owner := ifx allocator.proc then allocator else context.allocator;
        data, ok := File.read_entire_file(path, false, owner);
        if !ok return false;
        set_input_from_string(lexer, data);
        lexer.owned_input = true; lexer.input_allocator = owner;
        return true;
    }
}

#scope_module
Basic :: #import "Basic";
slice :: (s: string, a: int, b: int) -> string { return .{count = b-a, data = s.data+a}; }
starts_at :: (s: string, i: int, prefix: string) -> bool {
    if prefix.count > s.count-i return false;
    return slice(s, i, i+prefix.count) == prefix;
}
byte_at :: (s: string, i: int) -> u8 { if i >= s.count return 0; return s[i]; }
horizontal :: (c: u8) -> bool { return c == #char " " || c == #char "\t"; }
newline :: (c: u8) -> bool { return c == #char "\n" || c == #char "\r"; }
space :: (c: u8) -> bool { return c == #char " " || (c >= #char "\t" && c <= #char "\r"); }
digit :: (c: u8) -> bool { return c >= #char "0" && c <= #char "9"; }
letter :: (c: u8) -> bool { return (c >= #char "A" && c <= #char "Z") || (c >= #char "a" && c <= #char "z") || c == #char "_"; }
word_start :: (s: string, i: int) -> bool {
    c := byte_at(s, i);
    if c < 128 return letter(c);
    kind, length := scalar_class(s, i);
    return kind == 3;
}
word_end :: (s: string, i: int) -> int, bool {
    joined := false;
    while i < s.count {
        c := s[i];
        if letter(c) || digit(c) { i += 1; continue; }
        if c == #char "\\" {
            joined = true; i += 1;
            while horizontal(byte_at(s, i)) i += 1;
            continue;
        }
        if c < 128 break;
        kind, length := scalar_class(s, i);
        if kind < 2 break;
        i += length;
    }
    return i, joined;
}
// A compact note includes its punctuation, but not a following parameter
// separator, closing delimiter or semicolon. Its name is text, not a value.
note_end :: (s: string, i: int) -> int {
    if byte_at(s, i) == #char "(" {
        depth := 1; i += 1;
        while i < s.count && depth > 0 {
            c := s[i];
            if space(c) || c == 0 || c == #char ";" break;
            if c == #char "(" depth += 1;
            if c == #char ")" depth -= 1;
            i += 1;
        }
        return i;
    }
    while byte_at(s, i) == #char "," {
        value := i+1;
        if byte_at(s, value) == #char "-" value += 1;
        c := byte_at(s, value);
        if !digit(c) && !(c == #char "." && digit(byte_at(s, value+1))) break;
        // Borrow the number boundary without requesting a conversion or
        // marking the enclosing note as a deferred numeric literal.
        scratch: Lexer; number: Token;
        i = numeric(s, value, *number, *scratch, false);
    }
    return i;
}
// All transformed token values share one allocation lifetime. Unmodified
// spellings never visit the allocator.
decoded_storage :: (lexer: *Lexer, bytes: int, owner: Allocator) -> *u8 {
    lexer.decoded = cast(*u8) Basic.alloc(bytes, owner);
    lexer.decode_allocator = owner;
    return lexer.decoded;
}
canonical_name :: (l: *Lexer, source: string, allocator: Allocator) -> string {
    buf := decoded_storage(l, source.count, allocator);
    if buf == null return "";
    i := 0; n := 0;
    while i < source.count {
        if source[i] == 92 {
            i += 1;
            while horizontal(byte_at(source, i)) i += 1;
        } else {
            buf[n] = source[i]; n += 1; i += 1;
        }
    }
    return .{count = n, data = buf};
}
read_token :: (l: *Lexer, out: *Token, skip: bool, values: bool, allocator: Allocator) {
    while true {
        if l.cached {
            if out != *l.token out.* = l.token;
        } else {
            if l.decoded { Basic.free(l.decoded, l.decode_allocator); l.decoded = null; }
            owner := ifx allocator.proc then allocator else context.allocator;
            scan_token(l, out, owner, values);
            if out.type == .ERROR l.reported_error = true;
        }
        if !skip || (out.type != .COMMENT && out.type != .BLOCK_COMMENT) return;
        l.cached = false;
    }
}
// Only newline bytes interrupt linear byte-column advancement. Move the
// anchor while scanning them, then account for the final run in one addition.
note_newline :: (l: *Lexer, i: int) {
    if l.input[i] == 13 || i == 0 || l.input[i-1] != 13 l.line += 1;
    l.column = 1; l.offset = i+1;
}
scan_token :: (l: *Lexer, t: *Token, allocator: Allocator, values: bool) {
    l.literal_deferred = false;
    s := l.input;
    start := l.offset;
    while start < s.count {
        if space(s[start]) {
            if newline(s[start]) note_newline(l, start);
            start += 1; continue;
        }
        if s[start] < 128 break;
        kind, length := scalar_class(s, start);
        if kind != 1 break;
        start += length;
    }
    l.column += start - l.offset; l.offset = start;
    t.* = Token.{start = start, l0 = l.line, c0 = l.column};
    end := start;
    c := byte_at(s, start);
    if start == s.count t.type = .END_OF_INPUT;
    else if starts_at(s, start, "//") {
        t.type = .COMMENT; end += 2;
        while end < s.count && !newline(s[end]) end += 1;
    } else if starts_at(s, start, "/*") {
        t.type = .BLOCK_COMMENT; end += 2; depth := 1;
        while depth > 0 && end < s.count {
            if starts_at(s, end, "/*") { depth += 1; end += 2; }
            else if starts_at(s, end, "*/") { depth -= 1; end += 2; }
            else { if newline(s[end]) note_newline(l, end); end += 1; }
        }
        if depth != 0 t.error = "unterminated block comment";
    } else if c == #char "\"" || c == #char "'" || (c == #char "@" && byte_at(s, start+1) == #char "\"") {
        quote := start;
        if c == #char "@" quote += 1;
        end = quoted(s, quote, t, l, allocator, values);
        if c == #char "@" { t.type = .NOTE; t.ident_value.name = t.string_value; }
    } else if digit(c) || (c == #char "." && digit(byte_at(s, start+1))) {
        end = numeric(s, start, t, l, values);
    } else if c == #char "#" {
        name := start+1;
        while horizontal(byte_at(s, name)) name += 1;
        t.type = .DIRECTIVE; end += 1;
        if word_start(s, name) {
            end = word_end(s, name);
            t.ident_value.name = slice(s, name, end);
            if t.ident_value.name == "string" end = here_string(s, end, t, l, allocator, values);
        }
    } else if word_start(s, start) || c == #char "`" || c == #char "@" {
        name := start;
        if c == #char "`" || c == #char "@" name += 1;
        joined: bool;
        end, joined = word_end(s, name);
        if c == #char "@" {
            while byte_at(s, end) == #char ":" && word_start(s, end+1) {
                end = word_end(s, end+1);
            }
            end = note_end(s, end);
        }
        t.ident_value.name = slice(s, name, end);
        // Unquoted notes are literal metadata, including any compact payload.
        if joined && c != #char "@" {
            t.ident_value.name = canonical_name(l, t.ident_value.name, allocator);
            if l.decoded == null t.error = "out of memory decoding identifier";
        }
        t.type = keyword_type(t.ident_value.name);
        if c == #char "@" t.type = .NOTE;
    } else if c >= 128 {
        kind, length := scalar_class(s, start);
        t.error = "unexpected Unicode character";
        if length == 0 { length = 1; t.error = "invalid UTF-8 byte"; }
        end += length;
    } else {
        length: int;
        t.type, length = operator_token(s, start); end += length;
        if c == 0 t.error = "unexpected NUL byte";
    }
    l.column += end - l.offset; l.offset = end;
    t.end = end; t.l1 = l.line; t.c1 = l.column; t.text = slice(s, start, end);
    if t.error.count != 0 { t.type = .ERROR; l.literal_deferred = false; }
}

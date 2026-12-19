#import "Basic";
#scope_export;

// Text line reader over an in-memory source (or a whole file via start_file).
// Local view, trim, and parse helpers keep this module self-contained.

Text_File_Handler_Source_Kind :: enum {
    BORROWED;
    OWNED;
}

Text_File_Handler :: struct {
    name: string;
    full_path: string;
    source: string;
    source_kind: Text_File_Handler_Source_Kind;
    source_allocator: Allocator; // valid only while source_kind is OWNED
    position: int;
    line_number: int;
    version: int;
    failed: bool;
    comment_character: u8 = 35;
    do_version_number: bool = true;
}

#scope_file
#if OS != .WASM { File :: #import "File"; }

// View into existing bytes (not an owning copy).
tfh_view :: (data: *u8, count: int) -> string {
    result: string;
    result.data = data;
    result.count = count;
    if count < 0 {
        result.count = 0;
        result.data = null;
    }
    return result;
}

tfh_trim_right :: (line: string) -> string {
    end := line.count;
    while end > 0 {
        c := line[end - 1];
        // space, tab, CR, LF
        if c != 32 && c != 9 && c != 13 && c != 10 break;
        end -= 1;
    }
    return tfh_view(line.data, end);
}

tfh_trim :: (line: string) -> string {
    start := 0;
    while start < line.count {
        c := line[start];
        if c != 32 && c != 9 && c != 13 && c != 10 break;
        start += 1;
    }
    end := line.count;
    while end > start {
        c := line[end - 1];
        if c != 32 && c != 9 && c != 13 && c != 10 break;
        end -= 1;
    }
    return tfh_view(line.data + start, end - start);
}

tfh_find_comment :: (line: string, comment_character: u8) -> int {
    i := 0;
    while i < line.count {
        if line[i] == comment_character return i;
        i += 1;
    }
    return -1;
}

tfh_release_source :: (handler: *Text_File_Handler) {
    if handler.source_kind == .OWNED && handler.source.data != null {
        old_source := handler.source;
        old_allocator := handler.source_allocator;
        empty: string;
        handler.source = empty;
        handler.source_kind = .BORROWED;
        handler.source_allocator = .{};
        free(cast(*void) old_source.data, allocator = old_allocator);
    } else {
        empty: string;
        handler.source = empty;
        handler.source_kind = .BORROWED;
        handler.source_allocator = .{};
    }
}

tfh_start :: (handler: *Text_File_Handler, name: string, full_path: string, source: string, source_kind: Text_File_Handler_Source_Kind, source_allocator: Allocator) {
    tfh_release_source(handler);
    handler.name = name;
    handler.full_path = full_path;
    handler.source = source;
    handler.source_kind = source_kind;
    handler.source_allocator = source_allocator;
    handler.position = 0;
    handler.line_number = 0;
    handler.version = 0;
    handler.failed = false;
    if !handler.do_version_number return;
    // Probe a copy: only a complete [signed decimal] header consumes input.
    probe := handler.*;
    line, found := consume_next_line(*probe);
    line = tfh_trim(line);
    if !found || line.count < 3 || line[0] != 91 || line[line.count-1] != 93 return;
    digits := tfh_view(line.data + 1, line.count - 2);
    first := ifx digits[0] == #char "-" || digits[0] == #char "+" then 1 else 0;
    if first == digits.count || !is_digit(digits[first]) return;
    number, ok, rest := string_to_int(digits);
    if !ok || rest.count return;
    handler.version = number;
    handler.position = probe.position;
    handler.line_number = probe.line_number;
}

#scope_export
start_from_memory :: (handler: *Text_File_Handler, name: string, full_path: string, source: string) {
    allocator: Allocator;
    tfh_start(handler, name, full_path, source, .BORROWED, allocator);
}

#if OS != .WASM {
    start_file :: (handler: *Text_File_Handler, name: string, full_path: string, optional := false) -> bool {
        // read_entire_file transfers its buffer; keep the acquisition allocator for deinit.
        source_allocator := context.allocator;
        source, ok := File.read_entire_file(full_path, !optional, source_allocator);
        if !ok {
            handler.failed = true;
            return false;
        }
        tfh_start(handler, name, full_path, source, .OWNED, source_allocator);
        return true;
    }
}

// Read one physical line from a counted input and advance its borrowed view.
// Strip LF or CRLF, but keep blank lines, comments and other whitespace.
consume_next_line :: (source: *string) -> string, bool {
    if source == null || source.count <= 0 return "", false;
    length := 0;
    while length < source.count && source.data[length] != #char "\n" length += 1;
    consumed := length;
    if length < source.count {
        consumed += 1;
        if length > 0 && source.data[length - 1] == #char "\r" length -= 1;
    }
    line := tfh_view(source.data, length);
    source.data = source.data + consumed;
    source.count -= consumed;
    return line, true;
}

consume_next_line :: (handler: *Text_File_Handler) -> string, bool {
    while handler.position < handler.source.count {
        count := handler.source.count - handler.position;
        remaining := tfh_view(handler.source.data + handler.position, count);
        line, found := consume_next_line(*remaining);
        if !found break;
        handler.position += count - remaining.count;
        handler.line_number += 1;
        comment := tfh_find_comment(line, handler.comment_character);
        if comment >= 0 line = tfh_view(line.data, comment);
        line = tfh_trim_right(line);
        if line.count == 0 continue;
        return line, true;
    }
    empty: string;
    return empty, false;
}

deinit :: (handler: *Text_File_Handler) {
    tfh_release_source(handler);
    empty: string;
    handler.name = empty;
    handler.full_path = empty;
    handler.position = 0;
    handler.line_number = 0;
    handler.version = 0;
    handler.failed = false;
}

error :: (handler: *Text_File_Handler, message: string, args: ..Any) -> bool {
    handler.failed = true;
    log("%:%: %", handler.full_path, handler.line_number, tprint(message, ..args), flags = .ERROR);
    return false;
}

warn :: (handler: *Text_File_Handler, message: string, args: ..Any) {
    log("%:%: %", handler.full_path, handler.line_number, tprint(message, ..args), flags = .WARNING);
}

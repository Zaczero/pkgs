// Only private cross-stage users override the target's lexical path rules.
#scope_module
#module_parameters(path_os := OS);
#scope_export;
#load "search.jai";
#load "scan.jai";

// Basic owns the String_Builder API; this module builds text with it.
#import "Basic";
Basic :: #import "Basic";
#import "Unicode";

// Allocate the exact byte count once. Leading and trailing separators are
// independent, even without values. The caller owns any nonempty result.
join :: (values: ..string, separator := "", before_first := false, after_last := false) -> string, bool {
    n := 0;
    for values {
        if it.count < 0 || (it.count > 0 && it.data == null) return "", false;
        if n > Basic.S64_MAX - it.count return "", false;
        n += it.count;
    }
    seps := 0;
    if values.count > 1 seps = values.count - 1;
    if before_first {
        if seps == Basic.S64_MAX return "", false;
        seps += 1;
    }
    if after_last {
        if seps == Basic.S64_MAX return "", false;
        seps += 1;
    }
    if separator.count < 0 || (separator.count > 0 && separator.data == null) return "", false;
    if seps != 0 && separator.count > (Basic.S64_MAX - n) / seps return "", false;
    n += seps * separator.count;
    if n <= 0 return "", true;

    buf := cast(*u8) Basic.alloc(n);
    if buf == null return "", false;
    offset := 0;
    if before_first join_append(buf, *offset, separator);
    for values {
        if it_index != 0 join_append(buf, *offset, separator);
        join_append(buf, *offset, it);
    }
    if after_last join_append(buf, *offset, separator);
    result := to_string(buf, n);
    if result.count != n {
        Basic.free(buf);
        return "", false;
    }
    return result, true;
}

#scope_file
join_append :: (buf: *u8, offset: *int, value: string) {
    if value.count == 0 return;
    Basic.memcpy(buf + offset.*, value.data, value.count);
    offset.* += value.count;
}

split_at_match :: (value: string, at: int, width: int, $from_right := false) -> bool, string, string {
    value = string_normalize_view(value);
    if at < 0 || width == 0 {
        #if from_right return false, "", value;
        else return false, value, "";
    }
    left := value;
    left.count = at;
    right := value;
    right.count -= at + width;
    if right.count > 0 right.data += at + width;
    return true, left, right;
}

#scope_export
// Split at the first match. A missing or empty separator returns false, s, "".
split_from_left :: (s: string, separator: string) -> bool, string, string {
    separator = string_normalize_view(separator);
    return split_at_match(s, find_index_from_left(s, separator), separator.count);
}

// Split at the last match. A missing or empty separator returns false, "", s.
split_from_right :: (s: string, separator: string) -> bool, string, string {
    separator = string_normalize_view(separator);
    return split_at_match(s, find_index_from_right(s, separator), separator.count, from_right = true);
}

split_from_left :: (s: string, separator: u8) -> bool, string, string {
    return split_at_match(s, find_index_from_left(s, separator), 1);
}

split_from_right :: (s: string, separator: u8) -> bool, string, string {
    return split_at_match(s, find_index_from_right(s, separator), 1, from_right = true);
}

// Match any single byte in separators rather than the whole string.
split_from_left_by_any :: (value: string, separators: string) -> bool, string, string {
    return split_at_match(value, find_index_of_any_from_left(value, separators), 1);
}

// Split at the last matching byte. No match returns false, "", value.
split_from_right_by_any :: (value: string, separators: string) -> bool, string, string {
    return split_at_match(value, find_index_of_any_from_right(value, separators), 1, from_right = true);
}

begins_with :: (haystack: string, prefix: string) -> bool {
    haystack = string_normalize_view(haystack);
    prefix = string_normalize_view(prefix);
    if prefix.count > haystack.count return false;
    return string_region_equal(haystack, 0, prefix);
}

ends_with :: (haystack: string, suffix: string) -> bool {
    haystack = string_normalize_view(haystack);
    suffix = string_normalize_view(suffix);
    if suffix.count > haystack.count return false;
    return string_region_equal(haystack, haystack.count - suffix.count, suffix);
}

compare :: (a: string, b: string) -> int {
    a = string_normalize_view(a);
    b = string_normalize_view(b);
    limit := a.count;
    if b.count < limit limit = b.count;
    i := 0;
    while i < limit {
        if a[i] < b[i] return -1;
        if a[i] > b[i] return 1;
        i += 1;
    }
    if a.count < b.count return -1;
    if a.count > b.count return 1;
    return 0;
}

// The result owns only the descriptor array; its strings borrow s. Free the
// array through the allocator selected by the call's context.
// Integer separators name a byte, including unconstrained #char literals;
// all integer widths use the same checked conversion.
split :: (s: string, separator: $T) -> [] string {
    separator_view: string;
    separator_byte: u8;
    #if T == string {
        separator_view = separator;
    } else {
        #assert T == s8 || T == u8 || T == s16 || T == u16
            || T == s32 || T == u32 || T == s64 || T == u64;
        separator_byte = cast(u8) separator;
        separator_view = .{1, *separator_byte};
    }
    s = string_normalize_view(s);
    separator_view = string_normalize_view(separator_view);
    piece_count := 1;
    factor: Search_Factor;
    if separator_view.count > 0 && separator_view.count <= s.count {
        factor = prepare_search(separator_view, false);
        start := 0;
        while true {
            at := search_prepared(s, separator_view, start, false, factor);
            if at < 0 break;
            piece_count += 1;
            start = at + separator_view.count;
        }
    }

    parts: [..] string;
    array_reserve(*parts, piece_count);
    parts.count = piece_count;
    remainder := s;
    for i: 0..piece_count-2 {
        at := search_prepared(remainder, separator_view, 0, false, factor);
        parts[i] = slice(remainder, 0, at);
        start := at + separator_view.count;
        remainder = slice(remainder, start, remainder.count-start);
    }
    parts[piece_count-1] = remainder;
    return parts;
}

// Matching is byte-oriented, case-sensitive and anchored at both
// ends. Backslash quotes a byte; ! or ^ negates a class. Malformed patterns
// do not match. Patterns support *, ?, classes and inclusive ranges.
wildcard_match :: (s: string, pattern: string) -> bool {
    text_index := 0;
    pattern_index := 0;
    star_pattern := -1;
    star_text := 0;
    while text_index < s.count {
        if pattern_index < pattern.count && pattern[pattern_index] == #char "*" {
            pattern_index += 1;
            star_pattern = pattern_index;
            star_text = text_index;
            continue;
        }
        if pattern_index < pattern.count {
            matched, next := wildcard_match_byte(s[text_index], pattern, pattern_index);
            if next < 0 return false;
            if matched {
                text_index += 1;
                pattern_index = next;
                continue;
            }
        }
        if star_pattern < 0 return false;
        star_text += 1;
        text_index = star_text;
        pattern_index = star_pattern;
    }
    while pattern_index < pattern.count && pattern[pattern_index] == #char "*" {
        pattern_index += 1;
    }
    return pattern_index == pattern.count;
}

// Splits on LF, consuming a preceding CR as part of the delimiter. Unless
// skip_empty is true, empty lines are kept, including after a final LF.
// A positive max_results bounds the result; the last slot takes the unsplit
// remainder once the limit is reached. A nonpositive limit is unbounded.
// Only the descriptor array is allocated. Free it with array_free using the
// context allocator selected by the call. The strings borrow value's bytes;
// keep that storage alive while using them. An empty result allocates nothing.
line_split :: (value: string, max_results: int = 0, skip_empty: bool = false) -> [] string {
    value = string_normalize_view(value);
    piece_count := 0;
    start := 0;
    i := 0;
    while i < value.count {
        if value[i] != 10 {
            i += 1;
            continue;
        }
        if max_results > 0 && piece_count == max_results - 1 break;

        end := i;
        if end > start && value[end - 1] == 13 end -= 1;
        if !skip_empty || end != start piece_count += 1;
        start = i + 1;
        i = start;
    }
    if !skip_empty || start != value.count piece_count += 1;
    if piece_count == 0 return .{};

    parts: [..] string;
    array_reserve(*parts, piece_count);
    start = 0;
    i = 0;
    while i < value.count {
        if value[i] != 10 {
            i += 1;
            continue;
        }
        if max_results > 0 && parts.count == max_results - 1 break;

        end := i;
        if end > start && value[end - 1] == 13 end -= 1;
        piece := value;
        piece.count = end - start;
        if piece.count > 0 piece.data = piece.data + start;
        if !skip_empty || piece.count != 0 line_split_append(*parts, piece);
        start = i + 1;
        i = start;
    }
    piece := value;
    piece.count = value.count - start;
    if piece.count > 0 piece.data = piece.data + start;
    if !skip_empty || piece.count != 0 line_split_append(*parts, piece);
    return parts;
}

equal :: (a: string, b: string) -> bool {
    a = string_normalize_view(a);
    b = string_normalize_view(b);
    if a.count != b.count return false;
    return string_region_equal(a, 0, b);
}

starts_with :: (haystack: string, prefix: string) -> bool {
    return begins_with(haystack, prefix);
}

contains :: (haystack: string, needle: u8) -> bool {
    return find_index_from_left(haystack, needle) >= 0;
}

find_index_from_right :: (haystack: string, byte: u8, start_index: int = -1) -> int {
    s := string_normalize_view(haystack);
    i := s.count - 1;
    if start_index >= 0 && start_index < i i = start_index;
    while i >= 0 {
        if s[i] == byte return i;
        i -= 1;
    }
    return -1;
}

begins_with_nocase :: (haystack: string, prefix: string) -> bool {
    return equal_nocase(slice(haystack, 0, prefix.count), prefix);
}

ends_with_nocase :: (haystack: string, suffix: string) -> bool {
    haystack = string_normalize_view(haystack);
    suffix = string_normalize_view(suffix);
    if suffix.count > haystack.count return false;
    return equal_nocase(slice(haystack, haystack.count - suffix.count, suffix.count), suffix);
}

contains_any_character :: (value: string, characters: string) -> bool {
    return find_index_of_any_from_left(value, characters) >= 0;
}

find_index_of_any_from_left :: (value: string, characters: string, start: int = 0) -> int {
    value = string_normalize_view(value);
    for i: max(start, 0)..value.count-1 if is_any(value[i], characters) return i;
    return -1;
}

find_index_of_any_from_right :: (value: string, characters: string, start: int = -1) -> int {
    value = string_normalize_view(value);
    i := value.count-1;
    if start >= 0 && start < i i = start;
    while i >= 0 {
        if is_any(value[i], characters) return i;
        i -= 1;
    }
    return -1;
}

eat_spaces :: (value: string) -> string { return trim_left(value); }

// Borrow the first word and the remaining text, skipping leading and
// separating whitespace but preserving spaces inside the remainder.
break_by_spaces :: (value: string) -> string, string {
    word, found := parse_token(*value, delimiters = "");
    if !found return "", "";
    return word, eat_spaces(value);
}

// Skip leading spaces, then borrow a single delimiter byte or a run of
// bytes outside both sets. Leave the following separator for the next call.
// A null cursor or no token returns failure without consuming any input.
parse_token :: (line: *string, delimiters := ";=()", spaces := " \t\r\n") -> string, bool {
    if line == null return .{}, false;
    token := trim_left(line.*, spaces);
    if !token.count return .{}, false;

    n := 1;
    if !is_any(token[0], delimiters) {
        while n < token.count && !is_any(token[n], spaces) && !is_any(token[n], delimiters) n += 1;
    }
    line.* = advance(token, n);
    token.count = n;
    return token, true;
}

contains :: (haystack: string, needle: string) -> bool {
    return find_index_from_left(haystack, needle) >= 0;
}

// An empty substring never matches, regardless of the starting index.
find_index_from_left :: (haystack: string, needle: string, start_index: int = 0) -> int {
    haystack = string_normalize_view(haystack);
    needle = string_normalize_view(needle);
    i := start_index;
    if i < 0 i = 0;
    if needle.count == 0 return -1;
    return search_bytes(haystack, needle, i, false);
}

find_index_from_left :: (haystack: string, byte: u8, start_index: int = 0) -> int {
    haystack = string_normalize_view(haystack);
    i := start_index;
    if i < 0 i = 0;
    while i < haystack.count {
        if haystack[i] == byte return i;
        i += 1;
    }
    return -1;
}

// Search backward for a nonempty substring. Return -1 if absent.
find_index_from_right :: (haystack: string, needle: string, start: int = -1) -> int {
    haystack = string_normalize_view(haystack);
    needle = string_normalize_view(needle);
    if needle.count == 0 || needle.count > haystack.count return -1;
    i := haystack.count - needle.count;
    if start >= 0 && start < i i = start;
    last := haystack.count - needle.count;
    offset := search_bytes(haystack, needle, last-i, true);
    if offset < 0 return -1;
    return last-offset;
}

is_any :: (c: int, set: string) -> bool {
    set = string_normalize_view(set);
    i := 0;
    while i < set.count {
        if set[i] == c return true;
        i += 1;
    }
    return false;
}

// Return a borrowed view without leading bytes from cutset. The default
// cutset is ASCII space, tab, carriage return and line feed.
trim_left :: (value: string, cutset := " \t\r\n") -> string {
    value = string_normalize_view(value);
    start := 0;
    while start < value.count && is_any(value[start], cutset) start += 1;
    result := value;
    if start > 0 {
        result.data = result.data + start;
        result.count = value.count - start;
    }
    return result;
}

// Return a borrowed view without trailing bytes from cutset. The default
// cutset is ASCII space, tab, carriage return and line feed.
trim_right :: (value: string, cutset := " \t\r\n") -> string {
    value = string_normalize_view(value);
    end := value.count;
    while end > 0 && is_any(value[end - 1], cutset) end -= 1;
    result := value;
    result.count = end;
    return result;
}

// Return a borrowed view without leading or trailing ASCII space, tab,
// carriage return or line feed. No other whitespace is removed.
trim :: (value: string) -> string {
    return trim_right(trim_left(value));
}

// Return a borrowed view without leading or trailing bytes from cutset.
// Matches individual bytes, not Unicode characters or a substring.
trim :: (value: string, cutset: string) -> string {
    return trim_right(trim_left(value, cutset), cutset);
}

to_upper :: (c: int) -> int {
    if c >= 97 && c <= 122 return c - 32;
    return c;
}

c_style_strlen_bounded :: (value: *u8, max_count: int) -> int, bool {
    if value == null || max_count < 0 return 0, false;
    n := 0;
    while n < max_count {
        if value[n] == 0 return n, true;
        n += 1;
    }
    return max_count, false;
}

to_upper_in_place :: (value: string) {
    value = string_normalize_view(value);
    for i: 0..value.count-1 value.data[i] = cast(u8) to_upper(value.data[i]);
}

to_upper_copy :: (value: string) -> string {
    value = string_normalize_view(value);
    result := copy_string(value);
    to_upper_in_place(result);
    return result;
}

// Parse an entire decimal as binary64. Whitespace or any unconsumed suffix
// makes the status false; use Basic.string_to_float64 for prefix parsing.
string_to_float64_strict :: (value: string) -> float64, bool {
    value = string_normalize_view(value);
    if value.count > 0 && is_space(value[0]) return 0.0, false;
    result, success, rest := Basic.string_to_float64(value);
    return result, success && !rest.count;
}

// Pure Jai implementations keep the search/compare/slice surface available to
// both CTFE and native code.

#scope_file
wildcard_match_byte :: (byte: u8, pattern: string, index: int) -> bool, int {
    token := pattern[index];
    if token == #char "?" return true, index + 1;
    if token == #char "\\" {
        if index + 1 == pattern.count return false, -1;
        return byte == pattern[index + 1], index + 2;
    }
    if token != #char "[" return byte == token, index + 1;

    cursor := index + 1;
    negate := false;
    if cursor < pattern.count && (pattern[cursor] == #char "!" || pattern[cursor] == #char "^") {
        negate = true;
        cursor += 1;
    }
    matched := false;
    has_item := false;
    while cursor < pattern.count {
        if pattern[cursor] == #char "]" && has_item {
            return matched != negate, cursor + 1;
        }
        first := pattern[cursor];
        cursor += 1;
        if first == #char "\\" {
            if cursor == pattern.count return false, -1;
            first = pattern[cursor];
            cursor += 1;
        }
        last := first;
        if cursor + 1 < pattern.count && pattern[cursor] == #char "-" && pattern[cursor + 1] != #char "]" {
            cursor += 1;
            last = pattern[cursor];
            cursor += 1;
            if last == #char "\\" {
                if cursor == pattern.count return false, -1;
                last = pattern[cursor];
                cursor += 1;
            }
            if first > last return false, -1;
        }
        if byte >= first && byte <= last matched = true;
        has_item = true;
    }
    return false, -1;
}

// Both views are normalized and the needle fits at offset in haystack.
// Empty views need no valid pointer. A first-byte mismatch avoids a bulk call.
// Plain strings use built-in byte equality, independent of Basic or Preload.
string_region_equal :: (haystack: string, offset: int, needle: string) -> bool #no_context {
    if needle.count == 0 return true;
    region: string = .{needle.count, haystack.data + offset};
    if region.data.* != needle.data.* return false;
    return region == needle;
}

// The local descriptor starts empty and is changed only by checked reserve,
// checked growth, and this append. The allocator may have changed the input
// between passes, so the count is not guaranteed to match the reservation.
line_split_append :: (parts: *[..]string, piece: string) {
    if parts.count == parts.allocated {
        array_add(parts, piece);
        return;
    }
    parts.data[parts.count] = piece;
    parts.count += 1;
}

string_normalize_view :: (value: string) -> string {
    result := value;
    if result.count <= 0 {
        result.count = 0;
        return result;
    }
    if result.data == null result.count = 0;
    return result;
}
#scope_export

// Borrow up to count bytes, clamping negative arguments to zero. A start
// at or beyond the end returns a null view, not a pointer into the input.
slice :: (value: string, start: int, count: int) -> string {
    value = string_normalize_view(value);
    if start < 0 start = 0;
    if start >= value.count return .{};
    value.data += start;
    value.count -= start;
    if count < 0 count = 0;
    if count < value.count value.count = count;
    return value;
}

// Lexical path operations work on string bytes only and accept either
// separator; they do not inspect the filesystem.
path_strip_filename :: (path: string) -> string {
    return slice(path, 0, string_path_filename_start(path));
}

path_filename :: (path: string) -> string {
    start := string_path_filename_start(path);
    return slice(path, start, path.count - start);
}

basename :: path_filename;

// Borrow the filename without its last extension. Use path_filename to keep it.
path_basename :: (path: string) -> string {
    name := path_filename(path);
    dot := last_dot(name);
    if dot > 0 name.count = dot;
    return name;
}

path_extension :: (path: string) -> string, bool {
    name := path_filename(path);
    dot := last_dot(name);
    if dot <= 0 return "", false;
    return slice(name, dot + 1, name.count - dot - 1), true;
}

path_strip_extension :: (path: string) -> string {
    start := string_path_filename_start(path);
    dot := last_dot(slice(path, start, path.count - start));
    if dot <= 0 return path;
    return slice(path, 0, start + dot);
}

// Join paths without consulting the filesystem. Under an exact Windows
// extended-length prefix, append ordinary / separators as backslashes.
path_join :: (paths: ..string, separator: u8 = #char "/") -> string {
    measured: String_Path_Join_State;
    for paths {
        if !string_path_join_step(*measured, it, separator) return "";
    }
    if measured.count == 0 return "";

    output := cast(*u8) Basic.alloc(measured.count);
    if output == null return "";

    filled: String_Path_Join_State;
    for paths {
        if !string_path_join_step(*filled, it, separator, output, measured.count) {
            Basic.free(output);
            assert(false, "String.path_join measurement and fill disagree");
            return "";
        }
    }
    assert(filled.count == measured.count, "String.path_join output size changed while filling");
    return to_string(output, filled.count);
}

// Replace either path separator in place, using
// the supplied single byte or the default portable separator.
path_overwrite_separators :: (path: string, separator: u8 = #char "/") {
    path = string_normalize_view(path);
    for i: 0..path.count-1 {
        byte := path.data[i];
        if byte == #char "/" || byte == #char "\\" {
            path.data[i] = separator;
        }
    }
}

// All four results borrow the original path.
path_decomp :: (path: string) -> directory: string, basename: string, extension: string, basename_with_extension: string {
    path = string_normalize_view(path);
    start := string_path_filename_start(path);
    directory = slice(path, 0, start);
    basename_with_extension = slice(path, start, path.count-start);
    basename = basename_with_extension;
    extension = "";
    dot := last_dot(basename_with_extension);
    if dot > 0 {
        basename.count = dot;
        extension = slice(basename_with_extension, dot+1, basename_with_extension.count-dot-1);
    }
    return directory, basename, extension, basename_with_extension;
}

// Check the target platform's lexical roots without consulting the filesystem.
is_absolute_path :: (path: string) -> bool {
    root := string_path_parse_root(path);
    return string_path_root_is_absolute(root);
}

// Borrow the Windows drive, UNC server/share or device volume, excluding
// separators following the volume. Other targets have no volume prefix.
path_volume_name :: (path: string) -> string {
    #if path_os == .WINDOWS {
        root := string_path_parse_root(path);
        return slice(path, 0, root.prefix_count - root.trailing_separator_count);
    } else {
        return "";
    }
}

// Only the exact extended-length prefix disables Win32 slash and dot parsing.
path_is_verbatim :: (path: string) -> bool {
    #if path_os == .WINDOWS {
        return path.count >= 4 && path[0] == #char "\\" && path[1] == #char "\\"
            && path[2] == #char "?" && path[3] == #char "\\";
    } else {
        return false;
    }
}

#scope_file

String_Path_Root_Kind :: enum u8 {
    RELATIVE;
    POSIX_ROOT;
    WINDOWS_DRIVE_ROOT;
    WINDOWS_DRIVE_RELATIVE;
    WINDOWS_ROOT_RELATIVE;
    WINDOWS_UNC;
    WINDOWS_DEVICE;
}

String_Path_Root :: struct {
    kind: String_Path_Root_Kind = .RELATIVE;
    prefix_count: s64;
    trailing_separator_count: s64;
    drive_letter: u8;
    verbatim: bool;
}

String_Path_Join_State :: struct {
    count: s64;
    trailing_separator_count: s64;
    root: String_Path_Root;
}

string_path_is_separator :: (byte: u8, verbatim := false) -> bool #no_context {
    return (!verbatim && byte == #char "/") || byte == #char "\\";
}

string_path_is_ascii_letter :: (byte: u8) -> bool #no_context {
    return (byte >= #char "A" && byte <= #char "Z")
        || (byte >= #char "a" && byte <= #char "z");
}

string_path_lower_ascii :: (byte: u8) -> u8 #no_context {
    if byte >= #char "A" && byte <= #char "Z" return byte + 32;
    return byte;
}

string_path_leading_separators :: (path: string, start: s64 = 0, verbatim := false) -> s64 #no_context {
    count := start;
    while count < path.count && string_path_is_separator(path[count], verbatim) count += 1;
    return count;
}

string_path_trailing_separators :: (path: string, end: s64, verbatim := false) -> s64 #no_context {
    count := end;
    while count > 0 && string_path_is_separator(path[count - 1], verbatim) count -= 1;
    return end - count;
}

string_path_parse_unc_root :: (root: *String_Path_Root, path: string, start: s64) -> bool #no_context {
    server_start := string_path_leading_separators(path, start, root.verbatim);
    server_end := server_start;
    while server_end < path.count && !string_path_is_separator(path[server_end], root.verbatim) {
        server_end += 1;
    }
    if server_end == server_start return false;

    share_start := string_path_leading_separators(path, server_end, root.verbatim);
    share_end := share_start;
    while share_end < path.count && !string_path_is_separator(path[share_end], root.verbatim) {
        share_end += 1;
    }
    if share_end == share_start return false;

    root.kind = .WINDOWS_UNC;
    root.prefix_count = share_end;
    return true;
}

string_path_parse_root :: (path: string) -> String_Path_Root {
    path = string_normalize_view(path);
    root: String_Path_Root;
    if path.count == 0 return root;

    #if path_os == .WINDOWS {
        if path.count >= 4
            && string_path_is_separator(path[0])
            && string_path_is_separator(path[1])
            && (path[2] == #char "?" || path[2] == #char ".")
            && string_path_is_separator(path[3]) {
            root.verbatim = path_is_verbatim(path);
            if path.count >= 7
                && string_path_is_ascii_letter(path[4])
                && path[5] == #char ":"
                && string_path_is_separator(path[6], root.verbatim) {
                root.kind = .WINDOWS_DRIVE_ROOT;
                root.drive_letter = string_path_lower_ascii(path[4]);
                root.prefix_count = string_path_leading_separators(path, 6, root.verbatim);
                root.trailing_separator_count = root.prefix_count - 6;
                return root;
            }
            if path.count >= 8
                && string_path_lower_ascii(path[4]) == #char "u"
                && string_path_lower_ascii(path[5]) == #char "n"
                && string_path_lower_ascii(path[6]) == #char "c"
                && string_path_is_separator(path[7], root.verbatim) {
                if string_path_parse_unc_root(*root, path, 8) return root;
            }
            root.kind = .WINDOWS_DEVICE;
            root.prefix_count = 4;
            // The first component identifies the volume (e.g. Volume{...}
            // or pipe), not a directory that can be removed by a parent.
            while root.prefix_count < path.count && !string_path_is_separator(path[root.prefix_count], root.verbatim) {
                root.prefix_count += 1;
            }
            if root.prefix_count == 4 root.trailing_separator_count = 1;
            return root;
        }

        if path.count >= 2
            && string_path_is_separator(path[0])
            && string_path_is_separator(path[1]) {
            if string_path_parse_unc_root(*root, path, 2) return root;
            root.kind = .WINDOWS_ROOT_RELATIVE;
            root.prefix_count = string_path_leading_separators(path);
            root.trailing_separator_count = root.prefix_count;
            return root;
        }

        if path.count >= 2
            && string_path_is_ascii_letter(path[0])
            && path[1] == #char ":" {
            root.drive_letter = string_path_lower_ascii(path[0]);
            if path.count >= 3 && string_path_is_separator(path[2]) {
                root.kind = .WINDOWS_DRIVE_ROOT;
                root.prefix_count = string_path_leading_separators(path, 2);
                root.trailing_separator_count = root.prefix_count - 2;
            } else {
                root.kind = .WINDOWS_DRIVE_RELATIVE;
                root.prefix_count = 2;
            }
            return root;
        }

        if string_path_is_separator(path[0]) {
            root.kind = .WINDOWS_ROOT_RELATIVE;
            root.prefix_count = string_path_leading_separators(path);
            root.trailing_separator_count = root.prefix_count;
        }
    } else {
        if path[0] == #char "/" {
            root.kind = .POSIX_ROOT;
            root.prefix_count = string_path_leading_separators(path);
            root.trailing_separator_count = root.prefix_count;
        } else if path[0] == #char "\\" {
            root.prefix_count = string_path_leading_separators(path);
            root.trailing_separator_count = root.prefix_count;
        }
    }
    return root;
}

string_path_root_is_absolute :: (root: String_Path_Root) -> bool #no_context {
    #if path_os == .WINDOWS {
        return root.kind == .WINDOWS_DRIVE_ROOT
            || root.kind == .WINDOWS_UNC
            || root.kind == .WINDOWS_DEVICE;
    } else {
        return root.kind == .POSIX_ROOT;
    }
}

string_path_root_trailing_separators :: (root: String_Path_Root) -> s64 #no_context {
    return root.trailing_separator_count;
}

string_path_copy :: (
    output: *u8,
    output_capacity: s64,
    output_offset: s64,
    input: string,
    input_offset: s64,
    count: s64,
) {
    // Later absolute or root-relative operands can discard a larger prefix
    // than the final result. Keep only the final-sized prefix during replay;
    // later steps only trim suffix separators, append, or replace the state.
    if output != null && count > 0 {
        if output_offset >= output_capacity return;
        copy_count := count;
        available := output_capacity - output_offset;
        if copy_count > available copy_count = available;
        if copy_count > 0 {
            Basic.memcpy(output + output_offset, input.data + input_offset, copy_count);
        }
    }
}

string_path_join_reset :: (
    state: *String_Path_Join_State,
    path: string,
    root: String_Path_Root,
    output: *u8,
    output_capacity: s64,
) {
    state.count = path.count;
    state.trailing_separator_count = string_path_trailing_separators(path, path.count, root.verbatim);
    state.root = root;
    string_path_copy(output, output_capacity, 0, path, 0, path.count);
}

string_path_join_append :: (
    state: *String_Path_Join_State,
    path: string,
    path_start: s64,
    separator: u8,
    output: *u8,
    output_capacity: s64,
) -> bool {
    if path_start < 0 || path_start > path.count return false;
    if path_start == path.count return true;
    // Win32 does not translate / under an extended-length prefix. Convert
    // only newly appended ordinary components, never the existing path.
    #if path_os == .WINDOWS {
        if state.root.verbatim && separator == #char "/" separator = #char "\\";
    }
    right_start := string_path_leading_separators(path, path_start);
    right_count := path.count - right_start;

    left_end := state.count;
    trim_limit := left_end - state.root.prefix_count;
    if trim_limit < 0 return false;
    trim_count := state.trailing_separator_count;
    if trim_count > trim_limit trim_count = trim_limit;
    left_end -= trim_count;

    left_has_separator := false;
    if left_end > 0 {
        if left_end == state.count && state.trailing_separator_count > 0 {
            left_has_separator = true;
        } else if left_end == state.root.prefix_count && state.root.prefix_count > 0 {
            left_has_separator = state.root.trailing_separator_count > 0;
        }
    }

    drive_relative_root_only := false;
    #if path_os == .WINDOWS {
        drive_relative_root_only = state.root.kind == .WINDOWS_DRIVE_RELATIVE
            && left_end == state.root.prefix_count;
    }

    if right_count == 0 {
        state.count = left_end;
        if left_end > 0 && !left_has_separator && !drive_relative_root_only {
            if state.count == S64_MAX return false;
            if output != null && state.count < output_capacity output[state.count] = separator;
            state.count += 1;
            state.trailing_separator_count = 1;
        } else if left_end == state.root.prefix_count {
            state.trailing_separator_count = string_path_root_trailing_separators(state.root);
        } else {
            state.trailing_separator_count = 0;
        }
        return true;
    }

    needs_separator := left_end > 0 && !left_has_separator && !drive_relative_root_only;
    added_count := right_count;
    if needs_separator {
        if added_count == S64_MAX return false;
        added_count += 1;
    }
    if added_count > S64_MAX - left_end return false;

    state.count = left_end;
    if needs_separator {
        if output != null && state.count < output_capacity output[state.count] = separator;
        state.count += 1;
    }
    string_path_copy(output, output_capacity, state.count, path, right_start, right_count);
    #if path_os == .WINDOWS {
        if state.root.verbatim && output != null {
            end := min(output_capacity, state.count + right_count);
            for i: state.count..end-1 {
                if output[i] == #char "/" output[i] = #char "\\";
            }
        }
    }
    state.count += right_count;
    state.trailing_separator_count = string_path_trailing_separators(path, path.count);
    return true;
}

string_path_join_step :: (
    state: *String_Path_Join_State,
    operand: string,
    separator: u8,
    output: *u8 = null,
    output_capacity: s64 = 0,
) -> bool {
    operand = string_normalize_view(operand);
    if operand.count == 0 return true;
    root := string_path_parse_root(operand);

    if string_path_root_is_absolute(root) {
        string_path_join_reset(state, operand, root, output, output_capacity);
        return true;
    }

    #if path_os == .WINDOWS {
        if root.kind == .WINDOWS_ROOT_RELATIVE {
            if state.count > 0
                && (state.root.kind == .WINDOWS_DRIVE_ROOT
                    || state.root.kind == .WINDOWS_DRIVE_RELATIVE
                    || state.root.kind == .WINDOWS_UNC
                    || state.root.kind == .WINDOWS_DEVICE) {
                state.count = state.root.prefix_count;
                state.trailing_separator_count = string_path_root_trailing_separators(state.root);
                if state.root.kind == .WINDOWS_DRIVE_RELATIVE {
                    if state.count == S64_MAX return false;
                    if output != null && state.count < output_capacity {
                        output[state.count] = separator;
                    }
                    state.count += 1;
                    state.root.kind = .WINDOWS_DRIVE_ROOT;
                    state.root.prefix_count = state.count;
                    state.root.trailing_separator_count = 1;
                }
                return string_path_join_append(
                    state,
                    operand,
                    0,
                    separator,
                    output,
                    output_capacity,
                );
            }
            string_path_join_reset(state, operand, root, output, output_capacity);
            return true;
        }

        if root.kind == .WINDOWS_DRIVE_RELATIVE {
            same_drive := state.count > 0
                && (state.root.kind == .WINDOWS_DRIVE_ROOT
                    || state.root.kind == .WINDOWS_DRIVE_RELATIVE)
                && state.root.drive_letter == root.drive_letter;
            if same_drive {
                return string_path_join_append(
                    state,
                    operand,
                    2,
                    separator,
                    output,
                    output_capacity,
                );
            }
            string_path_join_reset(state, operand, root, output, output_capacity);
            return true;
        }
    }

    if state.count == 0 {
        string_path_join_reset(state, operand, root, output, output_capacity);
        return true;
    }
    return string_path_join_append(state, operand, 0, separator, output, output_capacity);
}

string_path_filename_start :: (path: string) -> s64 {
    start := 0;
    verbatim := false;
    #if path_os == .WINDOWS {
        root := string_path_parse_root(path);
        start = root.prefix_count;
        verbatim = root.verbatim;
    }
    for < path {
        if it_index < start break;
        if string_path_is_separator(it, verbatim) return it_index + 1;
    }
    return start;
}

last_dot :: (name: string) -> s64 {
    if name == ".." return -1;
    for < name if it == #char "." return it_index;
    return -1;
}

#scope_export

// Lexicographic byte comparison, also used as Sort's string comparator.
compare_strings :: (a: string, b: string) -> int { return compare(a, b); }

// Compare lexicographically, folding only ASCII uppercase to lowercase.
// The result is negative, zero, or positive.
compare_nocase :: (a: string, b: string) -> int {
    a = string_normalize_view(a);
    b = string_normalize_view(b);
    limit := a.count;
    if b.count < limit limit = b.count;
    i := 0;
    while i < limit {
        left := to_lower(cast(int) a[i]);
        right := to_lower(cast(int) b[i]);
        if left < right return -1;
        if left > right return 1;
        i += 1;
    }
    if a.count < b.count return -1;
    if a.count > b.count return 1;
    return 0;
}

equal_nocase :: (a: string, b: string) -> bool {
    return compare_nocase(a, b) == 0;
}

// Replace bytes in s that occur in chars, including NUL. Build membership
// before writing so chars may alias s.
replace_chars :: (s: string, chars: string, replacement: u8) {
    s = string_normalize_view(s);
    chars = string_normalize_view(chars);
    if s.count == 0 || chars.count == 0 return;

    selected: [256] bool;
    for chars selected[it] = true;
    for i: 0..s.count-1 {
        byte := s.data[i];
        if selected[byte] s.data[i] = replacement;
    }
}

// These declarations share equal's normalization. A plain string `==`
// expression uses built-in byte equality instead.
operator == :: (a: string, b: string) -> bool {
    return equal(a, b);
}

operator != :: (a: string, b: string) -> bool {
    return !equal(a, b);
}

// Allocating replace: size → alloc → fill → bounded to_string. The plain byte
// allocation preserves embedded NULs and gives native and CTFE the same owned
// result without requiring a builder lifecycle.
replace :: (value: string, old: string, new: string) -> string {
    value = string_normalize_view(value);
    old = string_normalize_view(old);
    new = string_normalize_view(new);
    if old.count == 0 return copy_string(value);
    // Count matches to size the result.
    matches: int = 0;
    i: int = 0;
    while true {
        at := search_bytes(value, old, i, false);
        if at < 0 break;
        matches += 1;
        i = at+old.count;
    }
    if matches == 0 return copy_string(value);

    difference := new.count - old.count;
    out_count: int = value.count;
    if difference >= 0 {
        if matches > 0 && difference > (9223372036854775807 - out_count) / matches return "";
        out_count += matches * difference;
    } else {
        amount := -difference;
        if matches > 9223372036854775807 / amount return "";
        reduction := matches * amount;
        if reduction > out_count out_count = 0;
        else out_count -= reduction;
    }
    if out_count == 0 return "";
    buf := cast(*u8) Basic.alloc(out_count);
    if buf == null return "";
    i = 0;
    o := 0;
    for 1..matches {
        at := search_bytes(value, old, i, false);
        if at > i { Basic.memcpy(buf+o, value.data+i, at-i); o += at-i; }
        if new.count > 0 { Basic.memcpy(buf+o, new.data, new.count); o += new.count; }
        i = at+old.count;
    }
    if i < value.count Basic.memcpy(buf+o, value.data+i, value.count-i);
    result := to_string(buf, out_count);
    if result.count != out_count {
        Basic.free(buf);
        return "";
    }
    return result;
}


// parse_int / parse_float advance a *string cursor. Whitespace is consumed
// before the token, but a malformed or overflowing token leaves its bytes in
// place so callers can report or retry the original input.
parse_int :: (value: *string, base: int = 10) -> int, bool {
    if value == null return 0, false;
    s := string_normalize_view(value.*);
    while s.count > 0 && is_space(cast(int) s[0]) {
        s.data = s.data + 1;
        s.count -= 1;
    }
    result, success, remainder := string_to_int(s, base);
    value.* = remainder;
    return result, success;
}

parse_int :: (value: *string, $T: Type) -> T, bool {
    if value == null return 0, false;
    s := string_normalize_view(value.*);
    while s.count > 0 && is_space(cast(int) s[0]) {
        s.data = s.data + 1;
        s.count -= 1;
    }
    if s.count == 0 {
        value.* = s;
        return 0, false;
    }
    result, success, remainder := string_to_int(s, 10, T);
    value.* = remainder;
    return result, success;
}

parse_float :: (value: *string) -> float64, bool {
    if value == null return 0.0, false;
    s := string_normalize_view(value.*);
    while s.count > 0 && is_space(cast(int) s[0]) {
        s.data = s.data + 1;
        s.count -= 1;
    }
    if s.count == 0 {
        value.* = s;
        return 0.0, false;
    }
    result, success, rest := Basic.string_to_float64(s);
    if !success {
        value.* = s;
        return 0.0, false;
    }
    value.* = rest;
    return result, true;
}

// Parse a decimal prefix (or lowercase inf/nan), returning the unconsumed
// suffix. Overflow yields signed infinity. Invalid input is left unconsumed,
// including leading spaces.
string_to_float64_new :: (value: string) -> bool, float64, string {
    input := string_normalize_view(value);
    index := 0;
    while index < input.count && is_space(cast(int) input[index]) index += 1;
    start := index;
    negative := false;
    if index < input.count && (input[index] == #char "+" || input[index] == #char "-") {
        negative = input[index] == #char "-";
        index += 1;
    }
    token := slice(input, index, 3);
    if token == "inf" || token == "nan" {
        bits: u64 = 0x7ff0000000000000;
        if token == "nan" bits |= 0x0008000000000000;
        if negative bits |= 0x8000000000000000;
        result := cast(*float64) *bits;
        return true, result.*, slice(input, index + 3, input.count);
    }
    tail := slice(input, start, input.count);
    result, success, rest := Basic.string_to_float64_ieee(tail);
    if !success return false, 0.0, value;
    return true, result, rest;
}

to_lower :: (c: int) -> int {
    if c >= 65 && c <= 90 return c + 32;
    return c;
}

to_lower_in_place :: (value: string) {
    value = string_normalize_view(value);
    for i: 0..value.count-1 value.data[i] = cast(u8) to_lower(value.data[i]);
}

to_lower_copy :: (value: string) -> string {
    value = string_normalize_view(value);
    result := copy_string(value);
    to_lower_in_place(result);
    return result;
}

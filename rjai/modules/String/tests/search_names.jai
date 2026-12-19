Basic :: #import "Basic";
S :: #import "String";
Byte_Search :: #type (text: string, value: u8, offset: int) -> int;
Substring_Search :: #type (text: string, value: string, offset: int) -> int;
check_positional :: (bytes: string, zero: u8, boundary: int) -> bool {
    if S.find_index_from_left(bytes, zero) != 1 || S.find_index_from_right(bytes, zero) != 3 return false;
    if S.find_index_from_left(bytes, zero, boundary) != 3 || S.find_index_from_right(bytes, zero, boundary) != 1 return false;
    if S.find_index_from_left("ababa", "ab", boundary) != 2 || S.find_index_from_right("ababa", "ab") != 2 return false;
    left_byte: Byte_Search = S.find_index_from_left;
    right_byte: Byte_Search = S.find_index_from_right;
    left_text: Substring_Search = S.find_index_from_left;
    right_text: Substring_Search = S.find_index_from_right;
    if left_byte(bytes, zero, boundary) != 3 || right_byte(bytes, zero, boundary) != 1 return false;
    return left_text("ababa", "ab", boundary) == 2 && right_text("ababa", "ab", boundary - 1) == 0;
}

// Counted strings can contain NUL; the trailing literal terminator is outside the view.
check_named :: (bytes: string, zero: u8, boundary: int) -> bool {
    if S.find_index_from_left(bytes, byte = 0) != 1 return false;
    if S.find_index_from_left(bytes, start_index = boundary, byte = zero) != 3 return false;
    if S.find_index_from_left("plain", byte = 0) != -1 return false;
    if S.find_index_from_right(bytes, byte = zero) != 3 return false;
    if S.find_index_from_right(bytes, byte = 0, start_index = boundary) != 1 return false;
    return S.find_index_from_left("ababa", "ab", start_index = boundary) == 2;
}

// A split borrows its input; joining the parts copies those bytes.
check_split_join :: (text: string) -> bool {
    found, left, right := S.split_from_right(text, "aba");
    if !found || left != "ab" || left.data != text.data || right.count != 0 return false;
    matched, prefix, suffix := S.split_from_left_by_any(text, "xb");
    if !matched || prefix != "a" || suffix.data != text.data + 2 return false;
    joined, ok := S.join(prefix, suffix, separator = "b");
    if !ok return false;
    defer Basic.free(joined.data);
    if joined != text || joined.data == text.data return false;
    edges, success := S.join(separator = ":", before_first = true, after_last = true);
    if !success return false;
    defer Basic.free(edges.data);
    return edges == "::";
}

// A missing separator consumes the last piece in the search direction.
check_split_end :: (text: string) -> bool {
    found, rest, piece := S.split_from_right(text, #char "|");
    if found || rest.count != 0 || piece != text || piece.data != text.data return false;
    found, rest, piece = S.split_from_right_by_any(text, "|,");
    if found || rest.count != 0 || piece != text return false;
    for separator: string.["::", ""] {
        found, rest, piece = S.split_from_right(text, separator);
        if found || rest.count != 0 || piece != text return false;
        found, piece, rest = S.split_from_left(text, separator);
        if found || rest.count != 0 || piece != text return false;
    }
    return true;
}

check_view :: (s: string) -> bool {
    if S.slice(s, 0, 0).data != s.data return false;
    if S.slice(s, 2, 0).data != s.data + 2 return false;
    if S.slice(s, s.count, 0).data != null return false;
    if S.slice(s, s.count+1, 1).data != null return false;
    return S.slice(s, -1, 1) == "f" && S.slice(s, 4, 0x7fffffffffffffff) == "bar";
}

check :: () -> bool {
    if !check_view("foo bar") return false;
    return check_positional("x\0y\0z", 0, 2) && check_named("x\0y\0z", 0, 2) && check_split_join("ababa") && check_split_end("line");
}
#assert #run check();
main :: () -> s32 { return ifx check() then 0 else 1; }

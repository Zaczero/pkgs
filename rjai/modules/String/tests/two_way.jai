// A periodic needle with overlapping matches, and a late non-periodic match
// after a longer run of identical blocks.
S :: #import "String";
B :: #import "Basic";

check_search :: () -> bool {
    pattern := "ababababababababab";
    text := "!abababababababababab?";
    if S.find_index_from_left(text, pattern) != 1 || S.find_index_from_left(text, pattern, 2) != 3 return false;
    if S.find_index_from_right(text, pattern) != 3 || S.find_index_from_right(text, pattern, 2) != 1 return false;
    pattern = "aaaaabaaaaabaaaaabaaaaac";
    text = "aaaaabaaaaabaaaaabaaaaabaaaaac";
    if !S.contains(text, pattern) || S.find_index_from_left(text, pattern) != 6 || S.find_index_from_right(text, pattern) != 6 return false;
    result := S.replace(text, pattern, "X"); defer B.free(result);
    if S.find_index_from_left("", "", 5) != -1 || S.find_index_from_right(text, "", 2) != -1 return false;
    return result == "aaaaabX" && !S.contains(text, "") && S.find_index_from_right(text, "") == -1;
}
#assert #run check_search();
main :: () -> s32 { return ifx check_search() then 0 else 1; }

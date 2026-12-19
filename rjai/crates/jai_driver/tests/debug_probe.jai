Pair :: struct { left: s8; right: int; }
Mode :: enum s32 { OFF :: -1; ON :: 5; }
inspect :: (
    input: int
) -> int #no_context {
    local := input + 10;
    pair: Pair = .{3, 42};
    text := "hello";
    fixed: [3] int = .[4, 5, 6];
    view: [] int = fixed;
    mode: Mode = .ON;
    {
        nested := pair.right;
        local = nested;
        observed = local;
    }
    return local + text.count + view[1] + cast(int) mode;
}
quiet_leaf :: (n: int) -> int #no_context #no_debug { return n; }
main :: () {
    inspect(quiet_leaf(7));
}

// Keep a real, inlinable operation for DWARF even when the caller ignores
// the return value. Debug information alone must not make dead work live.
#program_export observed: int;

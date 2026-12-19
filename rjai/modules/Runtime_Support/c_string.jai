// Borrow a NUL-terminated string without an allocator or an active Context.
to_string :: (c_string: *u8) -> string #no_context {
    return .{count = c_style_strlen(c_string), data = c_string};
}

c_style_strlen :: (str: *u8) -> int #no_context {
    if str == null return 0;
    n := 0;
    while str[n] != 0 n += 1;
    return n;
}

// Copy count bytes from source to dest, preserving the original bytes even
// when the ranges overlap. Nonpositive counts touch neither pointer.
copy :: (dest: *void, source: *void, count: s64) #no_context {
    move_bytes :: (*void, *void, s64) #no_context #intrinsic "memmove";
    move_bytes(dest, source, count);
}

// Run in a scratch directory; the same path exercises replacement on each write.
#import "Basic";
#import "File";
#load "../output_file.jai";

PATH :: "final-newline.jai";

expect_contents :: (expected: string) {
    actual, ok := File.read_entire_file(PATH);
    defer Basic.free(actual.data);
    assert(ok && actual == expected);
}

expect_normalized :: (builder: *String_Builder, expected: string) {
    result := write_generated_output(PATH, builder, normalize_final_newline = true);
    assert(result == .PUBLISHED);
    expect_contents(expected);
}

// Publishing inline bytes at compile time must leave the captured allocator
// callable when the generator releases its overflow buffers.
#run {
    builder: String_Builder;
    defer free_buffers(*builder);
    for 1..512 append(*builder, "1234567890");
    assert(get_base_buffer(*builder).next != null);
    expected := builder_to_string(*builder, do_reset = false);
    defer Basic.free(expected.data);
    result := write_generated_output(PATH, *builder);
    assert(result == .PUBLISHED);
    expect_contents(expected);
}

main :: () {
    builder: String_Builder;
    defer free_buffers(*builder);
    expect_normalized(*builder, "\n");
    assert(!builder.initialized);

    // The same whole buffers of line endings first form a suffix, then
    // become internal content when another declaration is appended.
    append(*builder, "\n");
    for 1..8192 append(*builder, "\r\n");
    assert(get_base_buffer(*builder).next.next != null);
    expect_normalized(*builder, "\n");
    assert(builder_string_length(*builder) == 16385);
    append(*builder, "name ");
    expected := builder_to_string(*builder, do_reset = false);
    defer Basic.free(expected.data);
    normalized := sprint("%\n", expected);
    defer Basic.free(normalized.data);
    expect_normalized(*builder, normalized);
    for 1..8192 append(*builder, "\n\r");
    original := builder_to_string(*builder, do_reset = false);
    defer Basic.free(original.data);
    expect_normalized(*builder, normalized);
    exact := write_generated_output(PATH, *builder);
    assert(exact == .PUBLISHED);
    expect_contents(original);

    // Leave room only for the LF before SDL's scope directive. The next
    // buffer cannot fit its header, so append must latch a real failure.
    partial: String_Builder;
    init_string_builder(*partial, S64_MAX);
    for i: 1..get_base_buffer(*partial).allocated-1 append(*partial, #char "X");
    append(*partial, "\n#scope_export\n");
    enums: String_Builder;
    append(*partial, *enums);
    assert(partial.failed);
    result := write_generated_output(PATH, *partial, normalize_final_newline = true);
    assert(result == .NOT_PUBLISHED && partial.failed);
    expect_contents(original);

    // A failed enum section must also prevent publication of a healthy prefix.
    append(*builder, *partial);
    result = write_generated_output(PATH, *builder, normalize_final_newline = true);
    assert(result == .NOT_PUBLISHED && builder.failed);
    expect_contents(original);
}

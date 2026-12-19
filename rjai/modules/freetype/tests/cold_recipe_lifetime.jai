// Cold-cache recipe control. Run in a fresh process with the same four
// absolute input/output arguments as generate.jai. The first recipe call must
// initialize Bindings_Generator without a preflight; the second follows an
// outer temporary rewind and overwrite.
#import "Basic";
#import "File";
#load "../recipe.jai";

assert_mark_unchanged :: (expected: Temporary_Storage_State) {
    actual := get_temporary_storage_mark();
    assert(actual.top_overflow_page == expected.top_overflow_page);
    assert(actual.current_page_bytes_occupied == expected.current_page_bytes_occupied);
    assert(actual.total_bytes_occupied == expected.total_bytes_occupied);
}

assert_generated_output :: (path: string) {
    auto_release_temp();
    generated, success := read_entire_file(path);
    assert(success);
    defer free(generated);
    assert(contains(generated, "FT_Init_FreeType"));
    assert(!contains(generated, "Jai_FT_Constant_"));
    assert(!contains(generated, "Jai_FT_Type_"));
}

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 5 {
        log_error("Usage: cold_recipe_lifetime INCLUDE ARCHIVE RECIPE OUTPUT");
        exit(2);
    }

    caller_mark := get_temporary_storage_mark();
    sentinel := cast(*u8) talloc(64);
    if !sentinel exit(1);
    for 0..63 sentinel[it] = cast(u8) (it + 1);
    outer_mark := get_temporary_storage_mark();

    if !generate_freetype(args[1], args[2], args[3], args[4]) exit(1);
    assert_mark_unchanged(outer_mark);
    assert_generated_output(args[4]);
    assert_mark_unchanged(outer_mark);
    for 0..63 assert(sentinel[it] == cast(u8) (it + 1));

    storage := context.temporary_storage;
    set_temporary_storage_mark(outer_mark);
    for outer_mark.current_page_bytes_occupied..storage.size-1 storage.data[it] = 0xA5;
    set_temporary_storage_mark(outer_mark);

    if !generate_freetype(args[1], args[2], args[3], args[4]) exit(1);
    assert_mark_unchanged(outer_mark);
    assert_generated_output(args[4]);
    assert_mark_unchanged(outer_mark);
    for 0..63 assert(sentinel[it] == cast(u8) (it + 1));
    set_temporary_storage_mark(caller_mark);
}

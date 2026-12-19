// Same-process generator lifetime control.
// Arguments: INCLUDE ARCHIVE GOOD_RECIPE BAD_RECIPE SUCCESS_OUTPUT FAILURE_OUTPUT.
#import "Basic";
#import "File";
#load "../recipe.jai";

Allocation_Counter :: struct {
    parent: Allocator;
    live_blocks: s64;
    saw_destroy_heap: bool;
}

count_allocations :: (
    mode: Allocator_Mode,
    size: s64,
    old_size: s64,
    old_memory: *void,
    allocator_data: *void,
) -> *void {
    counter := cast(*Allocation_Counter) allocator_data;
    if mode == .DESTROY_HEAP {
        counter.saw_destroy_heap = true;
        return null;
    }

    result := counter.parent.proc(mode, size, old_size, old_memory, counter.parent.data);
    if mode == .ALLOCATE && result counter.live_blocks += 1;
    else if mode == .RESIZE && result && !old_memory counter.live_blocks += 1;
    else if mode == .FREE && old_memory counter.live_blocks -= 1;
    return result;
}

assert_temp_mark :: (expected: Temporary_Storage_State, sentinel: *u8) {
    actual := get_temporary_storage_mark();
    assert(actual.top_overflow_page == expected.top_overflow_page);
    assert(actual.current_page_bytes_occupied == expected.current_page_bytes_occupied);
    assert(actual.total_bytes_occupied == expected.total_bytes_occupied);
    for 0..63 assert(sentinel[it] == cast(u8) (it + 1));
}

assert_generated_output :: (path: string) {
    auto_release_temp();
    contents, success := read_entire_file(path);
    assert(success);
    defer free(contents);
    assert(contains(contents, "FT_Init_FreeType"));
    assert(contains(contents, "Initialize a new FreeType library object."));
    assert(!contains(contents, "Jai_FT_Constant_"));
    assert(!contains(contents, "Jai_FT_Type_"));
    assert(!contains(contents, "Jai_FT_Value_"));
}

assert_preserved_output :: (path: string) {
    auto_release_temp();
    contents, success := read_entire_file(path);
    assert(success);
    defer free(contents);
    assert(contents == "kept-before-failure\n");
}

main :: () {
    caller_mark := get_temporary_storage_mark();
    defer set_temporary_storage_mark(caller_mark);

    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 7 {
        log_error("Usage: allocation_lifetime INCLUDE ARCHIVE GOOD_RECIPE BAD_RECIPE SUCCESS_OUTPUT FAILURE_OUTPUT");
        exit(2);
    }

    if !warm_generator_caches() exit(1);
    if !write_entire_file(args[6], "kept-before-failure\n") exit(1);
    set_temporary_storage_mark(caller_mark);

    sentinel := cast(*u8) talloc(64);
    if !sentinel exit(1);
    for 0..63 sentinel[it] = cast(u8) (it + 1);
    expected_mark := get_temporary_storage_mark();

    caller_counter: Allocation_Counter;
    caller_counter.parent = context.allocator;
    if !caller_counter.parent.proc caller_counter.parent = Context_Base.default_allocator;
    default_counter: Allocation_Counter;
    default_counter.parent = Context_Base.default_allocator;
    caller_allocator := Allocator.{proc = count_allocations, data = *caller_counter};
    default_allocator := Allocator.{proc = count_allocations, data = *default_counter};

    tracked_context := context;
    tracked_context.allocator = caller_allocator;
    paged_storage := cast(*Temporary_Storage_Paged_Alloc) tracked_context.temporary_storage;
    previous_overflow_allocator := paged_storage.overflow_allocator;
    paged_storage.overflow_allocator = default_allocator;
    defer paged_storage.overflow_allocator = previous_overflow_allocator;
    push_context tracked_context {
        run_allocation_checks(args, *caller_counter, *default_counter, expected_mark, sentinel);
    }
}

warm_generator_caches :: () -> bool {
    mark := get_temporary_storage_mark();
    push_allocator(context.default_allocator);
    loaded, error := load_libclang();
    if !loaded {
        log_error("%", error);
        return false;
    }
    get_default_system_include_paths();
    set_temporary_storage_mark(mark);
    return true;
}

run_allocation_checks :: (
    args: [] string,
    caller_counter: *Allocation_Counter,
    default_counter: *Allocation_Counter,
    expected_mark: Temporary_Storage_State,
    sentinel: *u8,
) {
    caller_baseline := caller_counter.live_blocks;
    default_baseline := default_counter.live_blocks;
    for 0..1 {
        if !generate_freetype(args[1], args[2], args[3], args[5]) exit(1);
        assert(caller_counter.live_blocks == caller_baseline);
        assert(default_counter.live_blocks == default_baseline);
        assert_temp_mark(expected_mark, sentinel);
        assert_generated_output(args[5]);
        assert(caller_counter.live_blocks == caller_baseline);
        assert(default_counter.live_blocks == default_baseline);
        assert_temp_mark(expected_mark, sentinel);

        if generate_freetype(args[1], args[2], args[4], args[6]) exit(1);
        assert(caller_counter.live_blocks == caller_baseline);
        assert(default_counter.live_blocks == default_baseline);
        assert_temp_mark(expected_mark, sentinel);
        assert_preserved_output(args[6]);
        assert(caller_counter.live_blocks == caller_baseline);
        assert(default_counter.live_blocks == default_baseline);
        assert_temp_mark(expected_mark, sentinel);
    }
    assert(!caller_counter.saw_destroy_heap);
    assert(!default_counter.saw_destroy_heap);
}

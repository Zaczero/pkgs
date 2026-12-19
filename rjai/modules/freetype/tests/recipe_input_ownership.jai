// Exercises recipe input copying and allocator ownership without generator callbacks.
#import "Basic";
#import "File";
#load "../recipe.jai";

Input_Allocator_State :: struct {
    backing: Allocator;
    live_allocations: s64;
}

tracked_input_allocation :: (
    mode: Allocator_Mode,
    size: s64,
    old_size: s64,
    old_memory: *void,
    allocator_data: *void,
) -> *void {
    state := cast(*Input_Allocator_State) allocator_data;
    if mode == .DESTROY_HEAP return null;
    memory := state.backing.proc(mode, size, old_size, old_memory, state.backing.data);
    if mode == .ALLOCATE && memory state.live_allocations += 1;
    else if mode == .RESIZE && memory && !old_memory state.live_allocations += 1;
    else if mode == .FREE && old_memory state.live_allocations -= 1;
    return memory;
}

assert_input_mark_unchanged :: (
    expected: Temporary_Storage_State,
    sentinel: *u8,
) {
    actual := get_temporary_storage_mark();
    assert(actual.top_overflow_page == expected.top_overflow_page);
    assert(actual.current_page_bytes_occupied == expected.current_page_bytes_occupied);
    assert(actual.total_bytes_occupied == expected.total_bytes_occupied);
    for 0..63 assert(sentinel[it] == cast(u8) (it + 1));
}

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 3 {
        log_error("Usage: recipe_input_ownership CONSTANTS_FILE MISSING_FILE");
        exit(2);
    }

    caller_mark := get_temporary_storage_mark();
    defer set_temporary_storage_mark(caller_mark);
    sentinel := cast(*u8) talloc(64);
    if !sentinel exit(1);
    for 0..63 sentinel[it] = cast(u8) (it + 1);
    expected_mark := get_temporary_storage_mark();

    state: Input_Allocator_State;
    state.backing = context.default_allocator;
    allocator := Allocator.{proc = tracked_input_allocation, data = *state};
    baseline := state.live_allocations;

    contents, success := read_freetype_constants(args[1], allocator);
    assert(success);
    assert(contains(contents, "JAI_FT_CONSTANT(FT_LOAD_TARGET_NORMAL)"));
    assert(state.live_allocations > baseline);
    assert_input_mark_unchanged(expected_mark, sentinel);
    free(contents, allocator);
    assert(state.live_allocations == baseline);
    assert_input_mark_unchanged(expected_mark, sentinel);

    missing, missing_success := read_freetype_constants(args[2], allocator);
    assert(!missing_success);
    assert(!missing);
    assert(state.live_allocations == baseline);
    assert_input_mark_unchanged(expected_mark, sentinel);
}
